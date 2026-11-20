//! Bounded review verdict shape shared by verifier responses.
//!
//! A review verdict is provider output like any other, but its natural shape is unbounded: finding
//! lists, quoted diffs, and per-file notes all fit in one object. The runner keeps the shape small
//! enough to fit a bounded output budget and rejects an oversized verdict with a mechanical
//! correction that names the offending field instead of restating the whole object.

use openengine_cluster_protocol::PayloadType;
use serde_json::{Value, json};

/// Maximum number of findings one verdict may carry.
pub(crate) const MAX_REVIEW_FINDINGS: usize = 8;
/// Maximum character count of one finding summary.
pub(crate) const MAX_REVIEW_FINDING_SUMMARY_CHARS: usize = 400;
/// Maximum character count of an optional `file:line` location.
pub(crate) const MAX_REVIEW_LOCATION_CHARS: usize = 256;
/// Maximum character count of a separate short verdict string.
pub(crate) const MAX_REVIEW_VERDICT_CHARS: usize = 64;
/// Maximum character count of the prospective change description / feedback message.
pub(crate) const MAX_REVIEW_MESSAGE_CHARS: usize = 4_000;

pub(crate) const FINDINGS_FIELD: &str = "findings";
pub(crate) const SUMMARY_FIELD: &str = "summary";
pub(crate) const LOCATION_FIELD: &str = "location";
pub(crate) const VERDICT_FIELD: &str = "verdict";
pub(crate) const TRUNCATED_FIELD: &str = "truncated";
pub(crate) const CRITERIA_FIELD: &str = "criteria";
pub(crate) const CRITERION_ID_FIELD: &str = "id";
pub(crate) const CRITERION_PASS_FIELD: &str = "pass";
pub(crate) const CRITERION_REASON_FIELD: &str = "reason";
pub(crate) const HEAD_REVISION_FIELD: &str = "headRevision";
pub(crate) const TRUNCATION_REASON: &str = "review_output_truncated";
/// Prefix of the runtime-synthesized truncation diagnostic, distinct from a provider reply.
pub(crate) const TRUNCATION_OUTCOME_PREFIX: &str = "review_output_truncated: ";
/// A verdict that broke the declared shape rather than the provider's output limit.
pub(crate) const INVALID_REASON: &str = "review_output_invalid";

/// Maximum number of acceptance criteria one verdict may report on.
pub(crate) const MAX_REVIEW_CRITERIA: usize = 32;
/// Maximum character count of one criterion identifier.
pub(crate) const MAX_REVIEW_CRITERION_ID_CHARS: usize = 128;
/// Maximum character count of one criterion reason.
pub(crate) const MAX_REVIEW_CRITERION_REASON_CHARS: usize = 240;

/// Unified diffs above this many bytes are replaced with a structured summary before review.
pub(crate) const DIFF_SUMMARY_THRESHOLD_BYTES: usize = 64 * 1024;

/// Field names that carry a unified diff or patch in a review input.
const DIFF_FIELDS: [&str; 4] = ["diff", "patch", "unifiedDiff", "changeDiff"];
/// Field names that a verdict must never use to carry raw material instead of a reason.
const QUOTED_MATERIAL_FIELDS: [&str; 5] = ["diff", "patch", "logs", "log", "body"];

/// Per-finding room for JSON keys, punctuation, and a short location. It is derived from the caps
/// above rather than from a provider catalog, because model identifiers remain opaque.
const FINDING_OUTPUT_CHARS: usize =
    MAX_REVIEW_FINDING_SUMMARY_CHARS + MAX_REVIEW_LOCATION_CHARS + 96;
const CRITERION_OUTPUT_CHARS: usize =
    MAX_REVIEW_CRITERION_ID_CHARS + MAX_REVIEW_CRITERION_REASON_CHARS + 96;
const REVIEW_OUTPUT_CHARS: usize =
    if MAX_REVIEW_CRITERIA * CRITERION_OUTPUT_CHARS > MAX_REVIEW_FINDINGS * FINDING_OUTPUT_CHARS {
        MAX_REVIEW_CRITERIA * CRITERION_OUTPUT_CHARS + MAX_REVIEW_MESSAGE_CHARS + 512
    } else {
        MAX_REVIEW_FINDINGS * FINDING_OUTPUT_CHARS + MAX_REVIEW_MESSAGE_CHARS + 512
    };

const fn round_up(value: usize, step: usize) -> usize {
    value.div_ceil(step) * step
}

/// Token budget sized to the bounded verdict shape. It is deliberately independent of any model
/// identifier; it is the fallback when a node declares no provider output limit.
pub(crate) const REVIEW_OUTPUT_TOKEN_BUDGET: u32 =
    round_up(REVIEW_OUTPUT_CHARS.div_ceil(4), 256) as u32;

/// The minimum provider output budget a bounded review verdict needs.
pub(crate) const fn required_output_tokens() -> u32 {
    REVIEW_OUTPUT_TOKEN_BUDGET
}

/// The effective output budget for a review verdict: the node's configured provider limit when it
/// has one, otherwise the schema-derived bound. Admission rejects a configured limit below
/// [`required_output_tokens`].
pub(crate) fn output_token_budget(declared: Option<u32>) -> u32 {
    declared.unwrap_or(REVIEW_OUTPUT_TOKEN_BUDGET)
}

/// Classifies an exhausted review correction. Only an actually unfinished JSON document is a
/// truncation; every other parse, envelope, or shape fault keeps the ordinary malformed outcome.
pub(crate) fn failure_reason(detail: &str) -> &'static str {
    let truncation = [
        "EOF while parsing",
        "unexpected end of input",
        "ended before",
        "ran out of input",
    ];
    if truncation.iter().any(|marker| detail.contains(marker)) {
        TRUNCATION_REASON
    } else {
        INVALID_REASON
    }
}

/// True when a declared payload contains a bounded verdict field anywhere in its structure.
///
/// Either `findings` or the compact per-criterion `criteria` array marks a review verdict, so a
/// graph can adopt the compact contract without keeping the older finding list.
pub(crate) fn payload_has_findings(payload: &PayloadType) -> bool {
    match payload {
        PayloadType::Record { fields } => fields.iter().any(|(name, field)| {
            matches!(name.as_str(), FINDINGS_FIELD | CRITERIA_FIELD)
                || payload_has_findings(&field.value_type)
        }),
        PayloadType::Array { items } => payload_has_findings(items),
        PayloadType::Null
        | PayloadType::Boolean
        | PayloadType::Integer
        | PayloadType::Number
        | PayloadType::String
        | PayloadType::Filepath
        | PayloadType::Enum { .. } => false,
    }
}

/// True when a declared diagnostic specifically carries the compact per-criterion verdict.
pub(crate) fn payload_has_criteria(payload: &PayloadType) -> bool {
    match payload {
        PayloadType::Record { fields } => fields.iter().any(|(name, field)| {
            name.as_str() == CRITERIA_FIELD || payload_has_criteria(&field.value_type)
        }),
        PayloadType::Array { items } => payload_has_criteria(items),
        PayloadType::Null
        | PayloadType::Boolean
        | PayloadType::Integer
        | PayloadType::Number
        | PayloadType::String
        | PayloadType::Filepath
        | PayloadType::Enum { .. } => false,
    }
}

/// Rejects an over-long verdict field, naming the exact field and its cap.
pub(crate) fn validate_review_value(path: &str, value: &Value) -> Result<(), String> {
    let Some(object) = value.as_object() else {
        return Ok(());
    };
    if let Some(message) = object.get("message").and_then(Value::as_str) {
        if is_placeholder(message) {
            return Err(format!(
                "{path}.message still holds the request placeholder; report the actual verdict"
            ));
        }
        let chars = message.chars().count();
        if chars > MAX_REVIEW_MESSAGE_CHARS {
            return Err(format!(
                "{path}.message is {chars} characters; the maximum is {MAX_REVIEW_MESSAGE_CHARS}"
            ));
        }
    }
    if let Some(verdict) = object.get(VERDICT_FIELD).and_then(Value::as_str) {
        let chars = verdict.chars().count();
        if chars > MAX_REVIEW_VERDICT_CHARS {
            return Err(format!(
                "{path}.{VERDICT_FIELD} is {chars} characters; the maximum is \
                 {MAX_REVIEW_VERDICT_CHARS}"
            ));
        }
    }
    for field in QUOTED_MATERIAL_FIELDS {
        if object.contains_key(field) {
            return Err(format!(
                "{path}.{field} must not quote a diff, log, or file body; use a short reason"
            ));
        }
    }
    if let Some(criteria) = object.get(CRITERIA_FIELD).and_then(Value::as_array) {
        if criteria.len() > MAX_REVIEW_CRITERIA {
            return Err(format!(
                "{path}.{CRITERIA_FIELD} has {} items; the maximum is {MAX_REVIEW_CRITERIA} \
                 criteria",
                criteria.len()
            ));
        }
        for (index, criterion) in criteria.iter().enumerate() {
            let Some(criterion) = criterion.as_object() else {
                continue;
            };
            if let Some(id) = criterion.get(CRITERION_ID_FIELD).and_then(Value::as_str) {
                if is_placeholder(id) {
                    return Err(format!(
                        "{path}.{CRITERIA_FIELD}[{index}].{CRITERION_ID_FIELD} still holds the \
                         request placeholder; report the actual criterion id"
                    ));
                }
                let chars = id.chars().count();
                if chars > MAX_REVIEW_CRITERION_ID_CHARS {
                    return Err(format!(
                        "{path}.{CRITERIA_FIELD}[{index}].{CRITERION_ID_FIELD} is {chars} \
                         characters; the maximum is {MAX_REVIEW_CRITERION_ID_CHARS}"
                    ));
                }
            }
            if let Some(reason) = criterion
                .get(CRITERION_REASON_FIELD)
                .and_then(Value::as_str)
            {
                if is_placeholder(reason) {
                    return Err(format!(
                        "{path}.{CRITERIA_FIELD}[{index}].{CRITERION_REASON_FIELD} still holds the \
                         request placeholder; report the actual reason"
                    ));
                }
                let chars = reason.chars().count();
                if chars > MAX_REVIEW_CRITERION_REASON_CHARS {
                    return Err(format!(
                        "{path}.{CRITERIA_FIELD}[{index}].{CRITERION_REASON_FIELD} is {chars} \
                         characters; the maximum is {MAX_REVIEW_CRITERION_REASON_CHARS}"
                    ));
                }
            }
        }
    }
    let Some(findings) = object.get(FINDINGS_FIELD).and_then(Value::as_array) else {
        return Ok(());
    };
    if findings.len() > MAX_REVIEW_FINDINGS {
        return Err(format!(
            "{path}.{FINDINGS_FIELD} has {} items; the maximum is {MAX_REVIEW_FINDINGS} findings",
            findings.len()
        ));
    }
    for (index, finding) in findings.iter().enumerate() {
        let Some(finding) = finding.as_object() else {
            continue;
        };
        if let Some(summary) = finding.get(SUMMARY_FIELD).and_then(Value::as_str) {
            let chars = summary.chars().count();
            if chars > MAX_REVIEW_FINDING_SUMMARY_CHARS {
                return Err(format!(
                    "{path}.{FINDINGS_FIELD}[{index}].{SUMMARY_FIELD} is {chars} characters; the \
                     maximum is {MAX_REVIEW_FINDING_SUMMARY_CHARS}"
                ));
            }
        }
        if let Some(location) = finding.get(LOCATION_FIELD).and_then(Value::as_str) {
            let chars = location.chars().count();
            if chars > MAX_REVIEW_LOCATION_CHARS {
                return Err(format!(
                    "{path}.{FINDINGS_FIELD}[{index}].{LOCATION_FIELD} is {chars} characters; the \
                     maximum is {MAX_REVIEW_LOCATION_CHARS}"
                ));
            }
        }
    }
    Ok(())
}

fn is_placeholder(value: &str) -> bool {
    matches!(
        value.trim(),
        "<criterion id>" | "<short reason>" | "<overall reason>" | "<reason>"
    )
}

/// Adds the same caps to the provider schema so the model sees them before writing.
pub(crate) fn annotate_schema(schema: &mut Value, constraints: bool) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    if let Some(properties) = object.get_mut("properties").and_then(Value::as_object_mut) {
        if let Some(findings) = properties.get_mut(FINDINGS_FIELD) {
            annotate_findings_schema(findings, constraints);
            if let Some(findings) = findings.as_object_mut() {
                findings.insert(
                    "description".to_owned(),
                    json!(format!(
                        "At most {MAX_REVIEW_FINDINGS} findings; never quote diffs. Each finding \
                         has a summary of at most {MAX_REVIEW_FINDING_SUMMARY_CHARS} characters \
                         and an optional file:line location."
                    )),
                );
            }
        }
        if let Some(criteria) = properties.get_mut(CRITERIA_FIELD) {
            annotate_criteria_schema(criteria, constraints);
            if let Some(criteria) = criteria.as_object_mut() {
                criteria.insert(
                    "description".to_owned(),
                    json!(format!(
                        "At most {MAX_REVIEW_CRITERIA} acceptance criteria. Each criterion has a \
                         short id, a boolean pass, and a reason of at most \
                         {MAX_REVIEW_CRITERION_REASON_CHARS} characters. Never paste diffs, logs, \
                         or file bodies."
                    )),
                );
            }
        }
        if let Some(message) = properties.get_mut("message") {
            annotate_string_schema(message, MAX_REVIEW_MESSAGE_CHARS, constraints);
        }
        if let Some(verdict) = properties.get_mut(VERDICT_FIELD) {
            annotate_string_schema(verdict, MAX_REVIEW_VERDICT_CHARS, constraints);
        }
    }
}

fn annotate_findings_schema(schema: &mut Value, constraints: bool) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    if let Some(any_of) = object.get_mut("anyOf").and_then(Value::as_array_mut) {
        for branch in any_of {
            annotate_findings_schema(branch, constraints);
        }
        return;
    }
    if object.get("type").and_then(Value::as_str) != Some("array") {
        return;
    }
    if constraints {
        object.insert("maxItems".to_owned(), json!(MAX_REVIEW_FINDINGS));
    }
    if let Some(items) = object.get_mut("items") {
        annotate_finding(items, constraints);
    }
}

fn annotate_string_schema(schema: &mut Value, max_length: usize, constraints: bool) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    if let Some(any_of) = object.get_mut("anyOf").and_then(Value::as_array_mut) {
        for branch in any_of {
            annotate_string_schema(branch, max_length, constraints);
        }
        return;
    }
    if constraints && object.get("type").and_then(Value::as_str) == Some("string") {
        object.insert("maxLength".to_owned(), json!(max_length));
    }
}

fn annotate_criteria_schema(schema: &mut Value, constraints: bool) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    if let Some(any_of) = object.get_mut("anyOf").and_then(Value::as_array_mut) {
        for branch in any_of {
            annotate_criteria_schema(branch, constraints);
        }
        return;
    }
    if object.get("type").and_then(Value::as_str) != Some("array") {
        return;
    }
    if constraints {
        object.insert("maxItems".to_owned(), json!(MAX_REVIEW_CRITERIA));
    }
    let Some(properties) = object
        .get_mut("items")
        .and_then(|items| items.as_object_mut())
        .and_then(|items| items.get_mut("properties"))
        .and_then(Value::as_object_mut)
    else {
        return;
    };
    if let Some(id) = properties.get_mut(CRITERION_ID_FIELD) {
        annotate_string_schema(id, MAX_REVIEW_CRITERION_ID_CHARS, constraints);
    }
    if let Some(reason) = properties.get_mut(CRITERION_REASON_FIELD) {
        annotate_string_schema(reason, MAX_REVIEW_CRITERION_REASON_CHARS, constraints);
    }
}

fn annotate_finding(schema: &mut Value, constraints: bool) {
    let Some(properties) = schema
        .as_object_mut()
        .and_then(|object| object.get_mut("properties"))
        .and_then(Value::as_object_mut)
    else {
        return;
    };
    if let Some(summary) = properties.get_mut(SUMMARY_FIELD) {
        annotate_string_schema(summary, MAX_REVIEW_FINDING_SUMMARY_CHARS, constraints);
    }
    if let Some(location) = properties.get_mut(LOCATION_FIELD) {
        annotate_string_schema(location, MAX_REVIEW_LOCATION_CHARS, constraints);
    }
}

/// The shape caps, independent of the provider's output limit.
pub(crate) fn schema_description() -> String {
    format!(
        "At most {MAX_REVIEW_FINDINGS} findings; each summary is at most \
         {MAX_REVIEW_FINDING_SUMMARY_CHARS} characters, each optional location is a short \
         file:line of at most {MAX_REVIEW_LOCATION_CHARS} characters, the message is at most \
         {MAX_REVIEW_MESSAGE_CHARS} characters, and the verdict string is at most \
         {MAX_REVIEW_VERDICT_CHARS} characters. At most {MAX_REVIEW_CRITERIA} criteria, each \
         with a short id, a boolean pass, and a reason of at most \
         {MAX_REVIEW_CRITERION_REASON_CHARS} characters. Do not quote diffs, logs, or file bodies."
    )
}

/// A prompt line stating the effective budget and shape, so the model does not try to fill the
/// provider's whole output window with quoted diffs.
pub(crate) fn guidance(diagnostic: &PayloadType, budget: u32) -> String {
    let shrink = if budget < REVIEW_OUTPUT_TOKEN_BUDGET {
        " The applied limit is below the shape budget; shorten the verdict to fit."
    } else {
        ""
    };
    let shape = if payload_has_criteria(diagnostic) {
        " Report every acceptance criterion as {id, pass, reason} and nothing else."
    } else {
        " Return the verdict with the bounded message and findings only."
    };
    format!(
        "Review output budget: at most {budget} tokens.{shrink} {}\n\
         {shape} Never quote a diff, log, or file body.\n",
        schema_description()
    )
}

/// Append any structured finding summaries that the message does not already contain, so the
/// bounded findings still reach the repair worker through the message feedback channel.
pub(crate) fn merge_findings_into_message(value: &mut Value, _path: &str) -> Result<(), String> {
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };
    let message = object
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_owned();
    let mut sections = Vec::new();
    if let Some(findings) = object.get(FINDINGS_FIELD).and_then(Value::as_array) {
        let mut lines = Vec::new();
        for finding in findings {
            let Some(finding) = finding.as_object() else {
                continue;
            };
            let Some(summary) = finding.get(SUMMARY_FIELD).and_then(Value::as_str) else {
                continue;
            };
            let summary = summary.trim();
            if summary.is_empty() || message.contains(summary) {
                continue;
            }
            match finding.get(LOCATION_FIELD).and_then(Value::as_str) {
                Some(location) if !location.trim().is_empty() => {
                    lines.push(format!("- {summary} ({})", location.trim()));
                }
                _ => lines.push(format!("- {summary}")),
            }
        }
        if !lines.is_empty() {
            sections.push(format!("Findings:\n{}", lines.join("\n")));
        }
    }
    if let Some(criteria) = object.get(CRITERIA_FIELD).and_then(Value::as_array) {
        let mut lines = Vec::new();
        for criterion in criteria {
            let Some(criterion) = criterion.as_object() else {
                continue;
            };
            let Some(id) = criterion.get(CRITERION_ID_FIELD).and_then(Value::as_str) else {
                continue;
            };
            let Some(reason) = criterion
                .get(CRITERION_REASON_FIELD)
                .and_then(Value::as_str)
            else {
                continue;
            };
            let id = id.trim();
            let reason = reason.trim();
            if id.is_empty() || reason.is_empty() || message.contains(reason) {
                continue;
            }
            let outcome =
                if criterion.get(CRITERION_PASS_FIELD).and_then(Value::as_bool) == Some(true) {
                    "pass"
                } else {
                    "fail"
                };
            lines.push(format!("- [{outcome}] {id}: {reason}"));
        }
        if !lines.is_empty() {
            sections.push(format!("Criteria:\n{}", lines.join("\n")));
        }
    }
    if sections.is_empty() {
        return Ok(());
    }
    let rendered = sections.join("\n\n");
    let message = if message.is_empty() {
        rendered
    } else {
        format!("{message}\n\n{rendered}")
    };
    // The structured fields are capped individually, so a full set can still exceed the message
    // cap. Keep the leading, most relevant feedback and name the truncation instead of rejecting a
    // successful verdict and losing its signals.
    let message = truncate_chars(message, MAX_REVIEW_MESSAGE_CHARS);
    object.insert("message".to_owned(), Value::String(message));
    Ok(())
}

fn truncate_chars(value: String, max: usize) -> String {
    if value.chars().count() <= max {
        return value;
    }
    let mut truncated: String = value.chars().take(max.saturating_sub(3)).collect();
    truncated.push_str("...");
    truncated
}

/// The smallest value that satisfies a declared payload type. Truncation replaces a missing
/// verifier answer, so the runtime must still be able to build a valid response envelope without
/// inventing review content.
pub(crate) fn default_payload_value(payload: &PayloadType) -> Value {
    match payload {
        PayloadType::Null => Value::Null,
        PayloadType::Boolean => json!(false),
        PayloadType::Integer => json!(0),
        PayloadType::Number => json!(0.0),
        PayloadType::String => json!(""),
        PayloadType::Record { fields } => Value::Object(
            fields
                .iter()
                .filter(|(_, field)| field.required)
                .map(|(name, field)| {
                    (
                        name.as_str().to_owned(),
                        default_payload_value(&field.value_type),
                    )
                })
                .collect(),
        ),
        PayloadType::Array { .. } => json!([]),
        PayloadType::Filepath => json!("."),
        PayloadType::Enum { values } => values
            .values()
            .first()
            .map_or(Value::Null, |label| json!(label.as_str())),
    }
}

/// A diagnostic that carries the truncation explanation in its required `message` field while
/// satisfying the rest of the declared shape.
pub(crate) fn diagnostic_with_message(payload: &PayloadType, message: &str) -> Value {
    match payload {
        PayloadType::String => json!(message),
        PayloadType::Record { fields } => Value::Object(
            fields
                .iter()
                .filter(|(_, field)| field.required)
                .map(|(name, field)| {
                    let value = if name.as_str() == "message" {
                        json!(message)
                    } else {
                        default_payload_value(&field.value_type)
                    };
                    (name.as_str().to_owned(), value)
                })
                .collect(),
        ),
        _ => default_payload_value(payload),
    }
}

/// A unified diff found in a review input, counted rather than copied.
#[derive(Default)]
struct DiffFile {
    path: String,
    hunks: usize,
    added: usize,
    removed: usize,
}

/// A review input after diff bounding, plus whether a summary replaced the full diff.
pub(crate) struct BoundedReviewInput {
    pub(crate) value: Value,
    pub(crate) summarized: bool,
}

/// Replaces an oversized unified diff in a review input with a structured summary.
///
/// The summary names changed files and counts hunks and added/removed lines, and carries the
/// caller's acceptance criteria. Non-review inputs are returned unchanged.
pub(crate) fn bound_input(input: &Value, review: bool) -> BoundedReviewInput {
    if !review {
        return BoundedReviewInput {
            value: input.clone(),
            summarized: false,
        };
    }
    let mut value = input.clone();
    let summarized = summarize_diffs(&mut value);
    BoundedReviewInput { value, summarized }
}

fn summarize_diffs(value: &mut Value) -> bool {
    let mut summarized = false;
    match value {
        Value::Object(object) => {
            let criteria = acceptance_criteria(object);
            let candidates = object
                .iter()
                .filter(|(field, value)| {
                    let Some(text) = value.as_str() else {
                        return false;
                    };
                    text.len() > DIFF_SUMMARY_THRESHOLD_BYTES
                        && (DIFF_FIELDS.contains(&field.as_str())
                            || text.contains("diff --git ")
                            || (text.contains("\n@@ ") && text.contains("\n--- ")))
                })
                .map(|(field, value)| {
                    (field.clone(), value.as_str().unwrap_or_default().to_owned())
                })
                .collect::<Vec<_>>();
            for (field, diff) in candidates {
                object.insert(field, summarize_text(&diff, &criteria));
                summarized = true;
            }
            for child in object.values_mut() {
                summarized |= summarize_diffs(child);
            }
        }
        Value::Array(items) => {
            for child in items {
                summarized |= summarize_diffs(child);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    summarized
}

/// Summarizes an oversized string field while keeping any non-diff setup or check evidence.
fn summarize_text(text: &str, criteria: &[String]) -> Value {
    if let Ok(mut parsed) = serde_json::from_str::<Value>(text) {
        if summarize_known_diffs(&mut parsed) {
            return parsed;
        }
    }
    diff_summary(text, criteria)
}

fn summarize_known_diffs(value: &mut Value) -> bool {
    let mut summarized = false;
    match value {
        Value::Object(object) => {
            let criteria = acceptance_criteria(object);
            for (field, child) in object.iter_mut() {
                let Some(text) = child.as_str() else {
                    continue;
                };
                if DIFF_FIELDS.contains(&field.as_str())
                    || text.contains("diff --git ")
                    || (text.contains("\n@@ ") && text.contains("\n--- "))
                {
                    *child = summarize_text(text, &criteria);
                    summarized = true;
                } else {
                    summarized |= summarize_known_diffs(child);
                }
            }
        }
        Value::Array(items) => {
            for child in items {
                summarized |= summarize_known_diffs(child);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    summarized
}

fn acceptance_criteria(object: &serde_json::Map<String, Value>) -> Vec<String> {
    for field in ["acceptanceCriteria", "acceptance_criteria", "criteria"] {
        if let Some(items) = object.get(field).and_then(Value::as_array) {
            let criteria = items
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .take(MAX_REVIEW_CRITERIA)
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>();
            if !criteria.is_empty() {
                return criteria;
            }
        }
    }
    object
        .get("task")
        .and_then(Value::as_str)
        .map(|task| {
            task.lines()
                .map(str::trim)
                .filter(|line| line.starts_with("- ") || line.starts_with("* "))
                .map(|line| {
                    line.trim_start_matches("- ")
                        .trim_start_matches("* ")
                        .trim()
                })
                .filter(|line| !line.is_empty())
                .take(MAX_REVIEW_CRITERIA)
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn diff_summary(diff: &str, criteria: &[String]) -> Value {
    let context = ["diff --git ", "\n--- a/", "\n@@ "]
        .into_iter()
        .filter_map(|marker| diff.find(marker))
        .min()
        .map(|start| diff[..start].trim())
        .filter(|context| !context.is_empty());
    let mut files: Vec<DiffFile> = Vec::new();
    let mut current: Option<DiffFile> = None;
    for line in diff.lines() {
        if let Some(path) = line
            .strip_prefix("diff --git ")
            .and_then(|rest| rest.rsplit_once(" b/"))
            .map(|(_, path)| path)
        {
            if let Some(file) = current.take() {
                files.push(file);
            }
            current = Some(DiffFile {
                path: path.to_owned(),
                ..DiffFile::default()
            });
            continue;
        }
        if line.starts_with("@@") {
            if let Some(file) = current.as_mut() {
                file.hunks += 1;
            }
            continue;
        }
        if line.starts_with("+++") || line.starts_with("---") {
            continue;
        }
        if let Some(file) = current.as_mut() {
            if line.starts_with('+') {
                file.added += 1;
            } else if line.starts_with('-') {
                file.removed += 1;
            }
        }
    }
    if let Some(file) = current {
        files.push(file);
    }
    let added = files.iter().map(|file| file.added).sum::<usize>();
    let removed = files.iter().map(|file| file.removed).sum::<usize>();
    let hunks = files.iter().map(|file| file.hunks).sum::<usize>();
    json!({
        "kind": "diff_summary",
        "filesChanged": files.len(),
        "files": files
            .iter()
            .map(|file| json!({
                "path": file.path,
                "hunks": file.hunks,
                "added": file.added,
                "removed": file.removed
            }))
            .collect::<Vec<_>>(),
        "hunks": hunks,
        "added": added,
        "removed": removed,
        "acceptanceCriteria": criteria,
        "context": context,
        "omittedDiffBytes": diff.len()
    })
}

/// A compact serialized review input for a reduced retry: the bounded summary, never the diff.
pub(crate) fn reduced_input_json(input: &Value) -> String {
    serde_json::to_string(&bound_input(input, true).value)
        .unwrap_or_else(|_| "{\"input\":\"unavailable\"}".to_owned())
}

/// Prompt guidance for every reviewer: never turn a review into a tree walk.
pub(crate) fn input_guidance(summarized: bool) -> &'static str {
    if summarized {
        "The input carries a structured change summary instead of the full diff. Do not re-read \
         the whole tree or paste file bodies; inspect only files named by the summary when needed.\n"
    } else {
        "Do not re-read the whole tree or paste diffs, logs, or file bodies; inspect only the \
         changed files and callers needed to decide each criterion.\n"
    }
}

/// Named attempts of the bounded review retry ladder, in order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReviewAttempt {
    FullInput,
    ReducedInput,
    VerdictOnly,
}

impl ReviewAttempt {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::FullInput => "full input",
            Self::ReducedInput => "reduced input",
            Self::VerdictOnly => "verdict-only",
        }
    }
}

/// The attempt that follows the given number of completed corrections.
pub(crate) const fn attempt_after(corrections: usize) -> ReviewAttempt {
    if corrections <= 1 {
        ReviewAttempt::ReducedInput
    } else {
        ReviewAttempt::VerdictOnly
    }
}

/// A verdict-only retry request: the compact skeleton, the rejection reason, and no prose.
pub(crate) fn verdict_only_prompt(
    contract: &super::NodeResponseContract,
    error: &super::NodeResponseError,
    attempt: ReviewAttempt,
) -> String {
    let skeleton = serde_json::to_string(&verdict_skeleton(contract))
        .unwrap_or_else(|_| "{\"response\":null}".to_owned());
    format!(
        "Review attempt ({}) after an unreadable verdict. Return only the bounded verdict object \
         and no prose. Do not re-read the whole tree, and never quote a diff, log, or file body. \
         Rejection detail: {}\nRequired response skeleton:\n{skeleton}\n",
        attempt.label(),
        error
    )
}

fn verdict_skeleton(contract: &super::NodeResponseContract) -> Value {
    let super::NodeResponseContract::Verifier {
        output,
        signals,
        diagnostic: diagnostic_schema,
    } = contract
    else {
        return json!({"response": null});
    };
    let mut actual = serde_json::Map::new();
    for (name, labels) in signals {
        let label = if name.as_str() == TRUNCATED_FIELD {
            "false"
        } else {
            labels
                .values()
                .iter()
                .find(|label| label.as_str() == "rejected")
                .or_else(|| labels.values().first())
                .map_or("", |label| label.as_str())
        };
        if !label.is_empty() {
            actual.insert(name.as_str().to_owned(), json!(label));
        }
    }
    let mut diagnostic = diagnostic_with_message(diagnostic_schema, "<overall reason>");
    if has_field(diagnostic_schema, CRITERIA_FIELD)
        && let Value::Object(object) = &mut diagnostic
    {
        object.insert(
            CRITERIA_FIELD.to_owned(),
            json!([{
                CRITERION_ID_FIELD: "<criterion id>",
                CRITERION_PASS_FIELD: false,
                CRITERION_REASON_FIELD: "<short reason>"
            }]),
        );
    }
    json!({
        "response": {
            "output": default_payload_value(output),
            "signals": actual,
            "diagnostic": diagnostic
        }
    })
}

fn has_field(payload: &PayloadType, wanted: &str) -> bool {
    match payload {
        PayloadType::Record { fields } => fields
            .iter()
            .any(|(name, field)| name.as_str() == wanted || has_field(&field.value_type, wanted)),
        PayloadType::Array { items } => has_field(items, wanted),
        PayloadType::Null
        | PayloadType::Boolean
        | PayloadType::Integer
        | PayloadType::Number
        | PayloadType::String
        | PayloadType::Filepath
        | PayloadType::Enum { .. } => false,
    }
}

/// A run-record receipt for an exhausted review attempt: the kept head plus the reason.
pub(crate) fn truncation_receipt(
    input: &Value,
    reason: &str,
    attempts: usize,
    corrections: &[String],
) -> Value {
    json!({
        "reviewReceipt": {
            HEAD_REVISION_FIELD: head_revision(input),
            "reason": reason,
            "attempts": attempts,
            "attemptLabels": [
                ReviewAttempt::FullInput.label(),
                ReviewAttempt::ReducedInput.label(),
                ReviewAttempt::VerdictOnly.label()
            ],
            "corrections": corrections
        }
    })
}

/// One bounded attempt record for an exhausted review receipt.
pub(crate) fn correction_detail(reason: &str, diagnostic: &super::NodeResponseError) -> String {
    let mut detail = format!("{reason}: {}", diagnostic.diagnostic());
    if let Some(rejected) = diagnostic.rejected() {
        detail.push_str("; rejected reply: ");
        detail.push_str(rejected);
    }
    detail
}

/// Reads the reviewed head revision from explicit, host-owned review-input fields only.
///
/// Free-text feedback is caller material and may quote an unrelated commit, so it is never
/// searched for provenance.
pub(crate) fn head_revision(input: &Value) -> Option<String> {
    fn text(object: &serde_json::Map<String, Value>, field: &str) -> Option<String> {
        object
            .get(field)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
    }

    fn nested(value: &Value, depth: usize) -> Option<String> {
        if depth == 0 {
            return None;
        }
        let object = value.as_object()?;
        for field in [HEAD_REVISION_FIELD, "reviewHead", "sourceRevision"] {
            if let Some(revision) = text(object, field) {
                return Some(revision);
            }
        }
        for field in ["reviewScope", "context", "delivery"] {
            if let Some(revision) = object.get(field).and_then(|value| nested(value, depth - 1)) {
                return Some(revision);
            }
        }
        None
    }

    nested(input, 3)
}
