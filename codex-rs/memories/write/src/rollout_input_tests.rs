use super::*;
use pretty_assertions::assert_eq;
use std::io::Write;

#[tokio::test]
async fn recent_rollout_items_bound_history_and_preserve_newest_records() -> anyhow::Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("rollout.jsonl");
    let mut file = std::fs::File::create(&path)?;
    let metadata = serde_json::json!({
        "timestamp": "2026-10-12T00:00:00Z",
        "type": "session_meta",
        "payload": codex_rollout::SessionMeta::default()
    });
    writeln!(file, "{metadata}")?;
    let old = serde_json::json!({
        "timestamp": "2026-10-12T00:00:00Z",
        "type": "response_item",
        "payload": {"type": "message", "role": "user", "content": [
            {"type": "input_text", "text": "older evidence".repeat(/*n*/ 20_000)}
        ]}
    });
    let old = serde_json::to_string(&old)?;
    for _ in 0..(MAX_ROLLOUT_BYTES / old.len() + 2) {
        writeln!(file, "{old}")?;
    }
    let mut newest = Vec::new();
    for text in ["recent question", "latest correction 🦀"] {
        // Neither an oversized nor a malformed record may hide the newest valid evidence.
        writeln!(file, "{}", "x".repeat(MAX_RECORD_BYTES + 1))?;
        file.write_all(b"\xff\n")?;
        let line = serde_json::json!({
            "timestamp": "2026-10-12T00:00:00Z",
            "type": "response_item",
            "payload": {"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": text}
            ]}
        });
        writeln!(file, "{line}")?;
        newest.push(codex_rollout::decode_rollout_line(line)?.item);
    }
    drop(file);

    let items = read_recent_rollout_items(&path).await?;
    assert_eq!(
        serde_json::to_value(&items[items.len() - newest.len()..])?,
        serde_json::to_value(&newest)?
    );
    let retained_bytes = items.iter().try_fold(/*init*/ 0, |bytes, item| {
        serde_json::to_vec(item).map(|json| bytes + json.len())
    })?;
    assert!(retained_bytes <= MAX_ROLLOUT_BYTES);
    let older_item_bytes =
        serde_json::to_vec(&codex_rollout::parse_rollout_line(&old)?.item)?.len();
    assert!(retained_bytes + older_item_bytes > MAX_ROLLOUT_BYTES);

    let mut metadata = metadata;
    metadata["payload"]["history_mode"] = serde_json::json!("future");
    std::fs::write(&path, format!("{metadata}\n{old}\n"))?;
    assert!(read_recent_rollout_items(&path).await.is_err());
    Ok(())
}

#[test]
fn extraction_chunks_preserve_unicode_evidence_with_bounded_messages() {
    let evidence = "User correction: 🐈\n".repeat(2_000);
    let mut reconstructed = String::new();
    for message in extraction_messages(&evidence) {
        let ResponseItem::Message { role, content, .. } = message else {
            panic!("message")
        };
        assert_eq!(role, "user");
        let [ContentItem::InputText { text }] = content.as_slice() else {
            panic!("text")
        };
        assert!(text.len() < 9_000);
        reconstructed.push_str(text);
    }
    assert_eq!(reconstructed, evidence);
}

#[test]
fn classifies_memory_excluded_fragments() {
    let cases = [
        (
            "# AGENTS.md instructions for /tmp\n\n<INSTRUCTIONS>\nbody\n</INSTRUCTIONS>",
            true,
        ),
        (
            "# AGENTS.md instructions\n\n<INSTRUCTIONS>\nbody\n</INSTRUCTIONS>",
            true,
        ),
        (
            "<skill>\n<name>demo</name>\n<path>skills/demo/SKILL.md</path>\nbody\n</skill>",
            true,
        ),
        (
            "<environment_context>\n<cwd>/tmp</cwd>\n</environment_context>",
            false,
        ),
        (
            "<subagent_notification>{\"agent_id\":\"a\",\"status\":\"completed\"}</subagent_notification>",
            false,
        ),
    ];

    for (text, expected) in cases {
        assert_eq!(
            is_memory_excluded_contextual_user_fragment(&ContentItem::InputText {
                text: text.to_string(),
            }),
            expected,
            "{text}",
        );
    }
}

#[test]
fn v1_rollout_segmentation_preserves_records_and_bounds_each_request() {
    let items = (0..7)
        .map(|index| {
            serde_json::json!({
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": format!("evidence-{index}-{}", "x".repeat(400))}]
            })
        })
        .collect::<Vec<_>>();
    let input = serde_json::to_string(&items).expect("serialize rollout");
    let chunks = split_rollout_contents(MemoryVersion::V1, &input, 1_024)
        .expect("segment rollout");
    assert!(chunks.len() > 1);

    let reconstructed = chunks
        .iter()
        .flat_map(|chunk| {
            let values: Vec<serde_json::Value> =
                serde_json::from_str(chunk).expect("each segment is valid JSON");
            values
        })
        .collect::<Vec<_>>();
    assert_eq!(reconstructed, items);
    assert!(chunks.iter().all(|chunk| chunk.len() <= 1_024));
}

#[test]
fn v1_rollout_segmentation_keeps_oversized_records_in_order() {
    let item = serde_json::json!({
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": "证据🧭".repeat(1_000)}]
    });
    let input = serde_json::to_string(&vec![item]).expect("serialize rollout");
    let serialized_item = serde_json::to_string(
        &serde_json::from_str::<Vec<serde_json::Value>>(&input)
            .expect("rollout array")
            .remove(0),
    )
    .expect("serialize item");
    let chunks = split_rollout_contents(MemoryVersion::V1, &input, 1_024)
        .expect("segment oversized record");
    let fragments = chunks
        .iter()
        .flat_map(|chunk| {
            let values: Vec<serde_json::Value> =
                serde_json::from_str(chunk).expect("each segment is valid JSON");
            values
        })
        .map(|value| {
            value["json_fragment"]
                .as_str()
                .expect("fragment string")
                .to_string()
        })
        .collect::<String>();

    assert!(chunks.len() > 1);
    assert_eq!(fragments, serialized_item);
    assert!(chunks.iter().all(|chunk| chunk.len() <= 1_024));
}

#[test]
fn v2_rollout_segmentation_preserves_rows_in_order() {
    let input = (0..8)
        .map(|index| {
            format!(
                "[human user]\n{{\"text\":\"evidence-{index}-{}\"}}\n",
                "x".repeat(300)
            )
        })
        .collect::<String>();
    let chunks = split_rollout_contents(MemoryVersion::V2, &input, 1_024)
        .expect("segment tiered rollout");

    assert!(chunks.len() > 1);
    assert_eq!(chunks.concat(), input);
    assert!(chunks.iter().all(|chunk| chunk.len() <= 1_024));
}

#[test]
fn v2_serialization_keeps_all_evidence_before_segmentation() {
    let item = |text: String| {
        RolloutItem::ResponseItem(
            ResponseItem::Message {
                status: None,
                encrypted_content: None,
                id: None,
                role: "user".to_string(),
                content: vec![ContentItem::InputText { text }],
                phase: None,
                internal_chat_message_metadata_passthrough: None,
            }
            .into(),
        )
    };
    let items = vec![
        item(format!("old-evidence-{}-old-tail", "x".repeat(20_000))),
        item("new-evidence".to_string()),
    ];

    let serialized = serialize_tiered_input(&items).expect("serialize all evidence");
    assert!(serialized.contains("old-evidence-"));
    assert!(serialized.contains("-old-tail"));
    assert!(serialized.contains("new-evidence"));

    let segments = split_rollout_contents(MemoryVersion::V2, &serialized, 4_096)
        .expect("segment serialized evidence");
    assert!(segments.len() > 1);
    assert_eq!(segments.concat(), serialized);
}
