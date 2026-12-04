//! Reads recent rollout evidence and selects v2 input by provenance in chronological order.
//! Human replies retain their questions; message media is replaced with placeholders.
//! Extraction chunks preserve sanitized evidence in order within bounded messages.

use codex_core::context::ContextualUserFragment;
use codex_core::context::MemoryContextFragment;
use codex_protocol::MemoryVersion;
use codex_protocol::ToolName;
use codex_protocol::models::ContentItem;
use codex_protocol::models::MessagePhase;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::request_user_input::RequestUserInputResponse;
use codex_rollout::ReverseJsonlScanner;
use codex_rollout::RolloutItem;
use codex_rollout::ScanOutcome;
use codex_rollout::open_rollout_seekable_reader;
use codex_rollout::should_persist_response_item_for_memories;
use codex_secrets::redact_secrets;
use codex_utils_output_truncation::TruncationPolicy;
use codex_utils_output_truncation::approx_bytes_for_tokens;
use codex_utils_output_truncation::truncate_text;
use std::collections::HashMap;
use std::io::BufRead;
use std::io::Read;
use std::path::Path;

const MAX_ROLLOUT_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// Keeps the newest sanitized evidence that fits the byte budget, then restores source order.
/// Compressed rollouts use the existing temporary-file reader. Older evidence and records over
/// the per-record limit are intentionally omitted; this is not a complete history for resume.
/// The first line must contain valid session metadata within the same record limit.
pub(crate) async fn read_recent_rollout_items(path: &Path) -> anyhow::Result<Vec<RolloutItem>> {
    let path = path.to_owned();
    let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<RolloutItem>> {
        let mut reader = open_rollout_seekable_reader(&path, || stop.is_closed())?;
        // Validate this session's format from its header, not metadata copied into fork history.
        // Bound the header read too: session metadata may contain large instructions or schemas.
        let mut header = String::new();
        std::io::BufReader::new((&mut reader).take(MAX_RECORD_BYTES as u64))
            .read_line(&mut header)?;
        anyhow::ensure!(
            matches!(
                codex_rollout::parse_rollout_line(&header)?.item,
                RolloutItem::SessionMeta(_)
            ),
            "memory extraction requires valid session metadata within the record limit"
        );
        let mut scanner = ReverseJsonlScanner::new(reader)?.with_max_record_bytes(MAX_RECORD_BYTES);
        let mut remaining = MAX_ROLLOUT_BYTES;
        let mut items = Vec::new();
        while !stop.is_closed() {
            let Some(outcome) = scanner.scan_next_rollout_line()? else {
                break;
            };
            let ScanOutcome::Parsed(mut line) = outcome else {
                continue;
            };
            if !matches!(
                &line.item,
                RolloutItem::ResponseItem(_) | RolloutItem::InterAgentCommunication(_)
            ) {
                continue;
            }
            if let RolloutItem::ResponseItem(item) = &mut line.item {
                let Some(sanitized) = sanitize_response_item_for_memories(&item.item) else {
                    continue;
                };
                item.item = sanitized;
            }
            let Some(next_remaining) = remaining.checked_sub(serde_json::to_vec(&line.item)?.len())
            else {
                break;
            };
            remaining = next_remaining;
            items.push(line.item);
        }
        items.reverse();
        Ok(items)
    });
    let result = task.await?;
    drop(keep_running);
    result
}

const TRUNCATION_RESERVE_BYTES: usize = 96;
const TOOL_OUTPUT_TOKENS: usize = 2_000;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Tier {
    Human,
    Final,
    OtherAgent,
    Commentary,
    Context,
    Tool,
}

/// Keep all sanitized evidence; request-size budgeting happens after serialization.
pub(crate) fn serialize_tiered_input(items: &[RolloutItem]) -> anyhow::Result<String> {
    let mut rows = Vec::new();
    let mut user_input_calls = HashMap::new();
    for item in items {
        let item = match item {
            RolloutItem::ResponseItem(item) => sanitize_response_item_for_memories(&item.item),
            RolloutItem::InterAgentCommunication(message) => Some(message.to_model_input_item()),
            RolloutItem::DynamicToolsUpdated { .. }
            | RolloutItem::SessionMeta(_)
            | RolloutItem::InterAgentCommunicationMetadata { .. }
            | RolloutItem::Compacted(_)
            | RolloutItem::TurnContext(_)
            | RolloutItem::RealtimeItem(_)
            | RolloutItem::WorldState(_)
            | RolloutItem::SecurityRiskScore(_)
            | RolloutItem::TokenUsageRecord(_)
            | RolloutItem::RetainedContext(_)
            | RolloutItem::EventMsg(_) => None,
        };
        let Some(mut item) = item else { continue };
        if let ResponseItem::Message { content, .. } = &mut item {
            for part in content {
                match part {
                    ContentItem::InputImage { .. } => {
                        *part = ContentItem::InputText {
                            text: "[image omitted]".into(),
                        };
                    }
                    ContentItem::InputAudio { .. } => {
                        *part = ContentItem::InputText {
                            text: "[audio omitted]".into(),
                        };
                    }
                    ContentItem::InputText { .. } | ContentItem::OutputText { .. } => {}
                }
            }
        }
        let question = match &item {
            ResponseItem::FunctionCall {
                name,
                namespace,
                call_id,
                arguments,
                ..
            } if name == "request_user_input"
                && ToolName::new(namespace.clone(), name).is_default_namespace() =>
            {
                user_input_calls.insert(call_id.clone(), arguments.clone());
                None
            }
            ResponseItem::FunctionCallOutput {
                call_id: Some(call_id),
                output,
                ..
            } if user_input_calls.contains_key(call_id)
                && output
                    .text_content()
                    .and_then(|text| serde_json::from_str::<RequestUserInputResponse>(text).ok())
                    .is_some_and(|reply| {
                        reply
                            .answers
                            .values()
                            .any(|answer| answer.answers.iter().any(|text| !text.trim().is_empty()))
                    }) =>
            {
                user_input_calls.remove(call_id)
            }
            _ => None,
        };
        let tier = match &item {
            ResponseItem::FunctionCallOutput { .. } if question.is_some() => Tier::Human,
            ResponseItem::AgentMessage { .. } => Tier::OtherAgent,
            ResponseItem::Message {
                role,
                content,
                phase,
                internal_chat_message_metadata_passthrough,
                ..
            } => {
                let agent_content = internal_chat_message_metadata_passthrough
                    .as_ref()
                    .and_then(|metadata| metadata.content_item_kinds.as_ref())
                    .is_some_and(|kinds| {
                        kinds.iter().any(|kind| kind.0.starts_with("multi_agent."))
                    })
                    || InterAgentCommunication::is_message_content(content)
                    || content.iter().any(|part| match part {
                        ContentItem::InputText { text } | ContentItem::OutputText { text, .. } => {
                            let text = text.trim_start();
                            text.starts_with("<subagent_notification>")
                                || (text.starts_with("Message Type:")
                                    && text
                                        .lines()
                                        .nth(1)
                                        .is_some_and(|line| line.starts_with("Task name:"))
                                    && text
                                        .lines()
                                        .nth(2)
                                        .is_some_and(|line| line.starts_with("Sender:"))
                                    && text.lines().nth(3) == Some("Payload:"))
                        }
                        _ => false,
                    });
                if agent_content {
                    Tier::OtherAgent
                } else if role == "user" {
                    let contextual = internal_chat_message_metadata_passthrough.as_ref()
                        .and_then(|metadata| metadata.content_item_kinds.as_ref())
                        .is_some_and(|kinds| !kinds.is_empty() && kinds.iter().all(|kind| !kind.0.starts_with("user.")))
                        || content.iter().any(|part| matches!(part, ContentItem::InputText { text }
                            if matches_marked_fragment(text, "<environment_context>", "</environment_context>")));
                    if contextual {
                        Tier::Context
                    } else {
                        Tier::Human
                    }
                } else if matches!(phase, Some(MessagePhase::Commentary)) {
                    Tier::Commentary
                } else {
                    Tier::Final
                }
            }
            _ => Tier::Tool,
        };
        let label = match tier {
            Tier::Human => "human user",
            Tier::Final => "assistant final",
            Tier::Commentary => "assistant commentary",
            Tier::OtherAgent => "other agent",
            Tier::Context => "harness context",
            Tier::Tool => "tool",
        };
        let text = serde_json::to_string(&item)?;
        let mut text = redact_secrets(match question {
            Some(question) => format!("Assistant question: {question}\nHuman reply: {text}"),
            None => text,
        });
        if tier == Tier::Tool
            && matches!(
                item,
                ResponseItem::FunctionCallOutput { .. }
                    | ResponseItem::CustomToolCallOutput { .. }
                    | ResponseItem::ToolSearchOutput { .. }
            )
        {
            text = truncate_text(
                &text,
                TruncationPolicy::Bytes(
                    approx_bytes_for_tokens(TOOL_OUTPUT_TOKENS)
                        .saturating_sub(TRUNCATION_RESERVE_BYTES),
                ),
            );
        }
        rows.push(format!("[{label}]\n{text}\n"));
    }
    Ok(rows.join(""))
}

pub(crate) fn split_rollout_contents(
    version: MemoryVersion,
    contents: &str,
    max_bytes: usize,
) -> anyhow::Result<Vec<String>> {
    anyhow::ensure!(max_bytes >= 1_024, "memory extraction segment budget is too small");
    match version {
        MemoryVersion::V1 => split_json_rollout_contents(contents, max_bytes),
        MemoryVersion::V2 => Ok(split_tiered_rollout_contents(contents, max_bytes)),
    }
}

fn split_json_rollout_contents(contents: &str, max_bytes: usize) -> anyhow::Result<Vec<String>> {
    let items: Vec<serde_json::Value> = serde_json::from_str(contents)?;
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut current_bytes = 2;

    for item in items {
        let serialized = serde_json::to_string(&item)?;
        if serialized.len().saturating_add(2) > max_bytes {
            flush_json_chunk(&mut chunks, &mut current, &mut current_bytes);
            let fragments = split_utf8(&serialized, (max_bytes / 4).max(1));
            let fragment_count = fragments.len();
            for (index, fragment) in fragments.into_iter().enumerate() {
                let record = serde_json::to_string(&serde_json::json!({
                    "type": "rollout_record_fragment",
                    "part": index + 1,
                    "parts": fragment_count,
                    "json_fragment": fragment,
                }))?;
                append_json_record(
                    &mut chunks,
                    &mut current,
                    &mut current_bytes,
                    record,
                    max_bytes,
                );
            }
        } else {
            append_json_record(
                &mut chunks,
                &mut current,
                &mut current_bytes,
                serialized,
                max_bytes,
            );
        }
    }

    flush_json_chunk(&mut chunks, &mut current, &mut current_bytes);
    if chunks.is_empty() {
        chunks.push("[]".to_string());
    }
    Ok(chunks)
}

fn append_json_record(
    chunks: &mut Vec<String>,
    current: &mut String,
    current_bytes: &mut usize,
    record: String,
    max_bytes: usize,
) {
    let separator_bytes = usize::from(!current.is_empty());
    if current_bytes
        .saturating_add(separator_bytes)
        .saturating_add(record.len())
        .saturating_add(1)
        > max_bytes
    {
        flush_json_chunk(chunks, current, current_bytes);
    }

    if !current.is_empty() {
        current.push(',');
        *current_bytes += 1;
    }
    current.push_str(&record);
    *current_bytes += record.len();
}

fn flush_json_chunk(chunks: &mut Vec<String>, current: &mut String, current_bytes: &mut usize) {
    if current.is_empty() {
        return;
    }
    let mut chunk = String::with_capacity(*current_bytes);
    chunk.push('[');
    chunk.push_str(current);
    chunk.push(']');
    chunks.push(chunk);
    current.clear();
    *current_bytes = 2;
}

fn split_tiered_rollout_contents(contents: &str, max_bytes: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut row = String::new();

    for line in contents.split_inclusive('\n') {
        if is_tiered_row_start(line) && !row.is_empty() {
            append_text_row(&mut chunks, &mut current, &row, max_bytes);
            row.clear();
        }
        row.push_str(line);
    }
    if !row.is_empty() {
        append_text_row(&mut chunks, &mut current, &row, max_bytes);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    if chunks.is_empty() {
        chunks.push(String::new());
    }
    chunks
}

fn is_tiered_row_start(line: &str) -> bool {
    matches!(
        line.trim_end(),
        "[human user]"
            | "[assistant final]"
            | "[assistant commentary]"
            | "[other agent]"
            | "[harness context]"
            | "[tool]"
            | "[... response items omitted ...]"
    )
}

fn append_text_row(chunks: &mut Vec<String>, current: &mut String, row: &str, max_bytes: usize) {
    if row.len() > max_bytes {
        if !current.is_empty() {
            chunks.push(std::mem::take(current));
        }
        let fragments = split_utf8(row, max_bytes);
        chunks.extend(fragments.into_iter().map(str::to_string));
    } else {
        if current.len().saturating_add(row.len()) > max_bytes && !current.is_empty() {
            chunks.push(std::mem::take(current));
        }
        current.push_str(row);
    }
}

fn split_utf8(text: &str, max_bytes: usize) -> Vec<&str> {
    let mut chunks = Vec::new();
    let mut remaining = text;
    while !remaining.is_empty() {
        let mut end = remaining.floor_char_boundary(max_bytes.min(remaining.len()));
        if end == 0 {
            end = remaining
                .char_indices()
                .nth(1)
                .map_or(remaining.len(), |(index, _)| index);
        }
        chunks.push(&remaining[..end]);
        remaining = &remaining[end..];
    }
    chunks
}

/// Splits already-budgeted extraction input without dropping evidence.
pub(crate) fn extraction_messages(mut text: &str) -> Vec<ResponseItem> {
    let mut messages = Vec::new();
    while !text.is_empty() {
        let end = text.floor_char_boundary(text.len().min(8_900));
        messages.push(ContextualUserFragment::into(
            MemoryContextFragment::ExtractionEvidence(text[..end].to_string()),
        ));
        text = &text[end..];
    }
    messages
}

pub(crate) fn sanitize_response_item_for_memories(item: &ResponseItem) -> Option<ResponseItem> {
    if !should_persist_response_item_for_memories(item) {
        return None;
    }

    let mut item = item.clone();
    item.clear_encrypted_content();
    if let ResponseItem::Message {
        role,
        content,
        status,
        ..
    } = &mut item
        && role == "user"
    {
        *status = None;
        content.retain(|content_item| !is_memory_excluded_contextual_user_fragment(content_item));
        if content.is_empty() {
            return None;
        }
    }

    Some(item)
}

fn is_memory_excluded_contextual_user_fragment(content_item: &ContentItem) -> bool {
    let ContentItem::InputText { text } = content_item else {
        return false;
    };

    matches_marked_fragment(text, "# AGENTS.md instructions", "</INSTRUCTIONS>")
        || matches_marked_fragment(text, "<skill>", "</skill>")
}

fn matches_marked_fragment(text: &str, start_marker: &str, end_marker: &str) -> bool {
    let trimmed = text.trim_start();
    let starts_with_marker = trimmed
        .get(..start_marker.len())
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(start_marker));
    let trimmed = trimmed.trim_end();
    let ends_with_marker = trimmed
        .get(trimmed.len().saturating_sub(end_marker.len())..)
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(end_marker));
    starts_with_marker && ends_with_marker
}

#[cfg(test)]
#[path = "rollout_input_tests.rs"]
mod tests;
