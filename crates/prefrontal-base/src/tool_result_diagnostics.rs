//! Incremental, read-only inspection of the text runners showed to models.

use async_trait::async_trait;
use cortexkit_role_llm_runner::errors::{
    ServedBytesChangedDetail, SEALED_HISTORY_NOT_REQUESTED, SERVED_BYTES_CHANGED,
};
use prefrontal_core_store::{diagnostics::ToolDumpHit, AlfonsoCoreStore};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

pub const PASS_ROWS: usize = 2_000;
const PASS_BYTES: u64 = 8 * 1024 * 1024;
pub const RUNNER_PASS_BYTES: u64 = PASS_BYTES;
pub static SCAN_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn excerpt(text: &str) -> String {
    fn truncate(text: &mut String, budget: usize) {
        let mut end = text.len().min(budget);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    let text = text.trim();
    // Even a result exactly at the minimum size for detection remains an
    // excerpt, not a stored copy of the whole output.
    let budget = text.len().saturating_sub(1).min(200);
    let mut prefix = text.chars().take(200).collect::<String>();
    truncate(&mut prefix, budget);
    let mut neutralized = prefrontal_core::wakes::render::sanitize_wake_value(&prefix);
    truncate(&mut neutralized, 200);
    neutralized
}

pub async fn collect_source(
    store: &AlfonsoCoreStore,
    source: &dyn ToolResultSource,
    now: i64,
    limit: usize,
) -> Result<u64, String> {
    let key = source.key();
    let cursor = load_cursor(store, &key)?.unwrap_or(Value::Null);
    let scan = source.scan(cursor, limit).await?;
    save_scan(store, &key, now, scan)
}

fn load_cursor(store: &AlfonsoCoreStore, key: &str) -> Result<Option<Value>, String> {
    Ok(store
        .diagnostics_tool_cursor(key)?
        .and_then(|text| serde_json::from_str(&text).ok()))
}

fn save_scan(store: &AlfonsoCoreStore, key: &str, now: i64, scan: Scan) -> Result<u64, String> {
    let hits = scan
        .rows
        .into_iter()
        .filter(|row| is_json_dump(&row.tool, &row.text))
        .map(|row| ToolDumpHit {
            event_id: row.id,
            tool: row.tool,
            // Source identity disambiguates equal session ids from different runners.
            session_id: format!("{key}:{}", row.session_id),
            time_ms: row.time_ms,
            excerpt: excerpt(&row.text),
        })
        .collect::<Vec<_>>();
    store.diagnostics_save_tool_scan(
        key,
        &scan.cursor.to_string(),
        &hits,
        now.saturating_sub(crate::diagnostics_findings::MAX_WINDOW_MS),
        scan.reset,
    )?;
    Ok(scan.bytes_read)
}

pub struct ToolResultRow {
    pub id: String,
    pub tool: String,
    pub session_id: String,
    pub time_ms: i64,
    pub text: String,
}

pub struct Scan {
    pub cursor: Value,
    pub rows: Vec<ToolResultRow>,
    pub bytes_read: u64,
    pub reset: bool,
}

/// Sources own their paging contract, not the detector or evidence storage.
/// Implementations must only read their runner's data and bound each pass.
#[async_trait]
pub trait ToolResultSource: Send + Sync {
    fn key(&self) -> String;
    async fn scan(&self, cursor: Value, limit: usize) -> Result<Scan, String>;
}

fn text_parts(content: &Value) -> String {
    if let Some(text) = content.as_str() {
        return text.into();
    }
    content
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn timestamp(value: &Value) -> i64 {
    value
        .as_i64()
        .or_else(|| {
            value.as_str().and_then(|text| {
                chrono::DateTime::parse_from_rfc3339(text)
                    .ok()
                    .map(|time| time.timestamp_millis())
            })
        })
        .unwrap_or(0)
}

pub struct RunnerSource<'a> {
    pub session_id: String,
    pub source_key: String,
    pub port: &'a dyn crate::runner_head::RunnerHeadPort,
    pub max_bytes: u64,
}

const MAX_PENDING_RUNNER_CALLS: usize = 200;
// Bound the RPCs before saving progress; the caller's timeout can cancel a scan
// before it returns its checkpoint.
const MAX_REFUSED_HISTORY_SKIPS: usize = 64;
const RECOVERY_CURSOR: &str = "oversize_recovery_cursor";
const REFUSED_HISTORY: &str = "refused_history";
const LAST_SKIPPED_REFUSAL: &str = "last_skipped_refused_ordinal";

#[derive(Clone, Copy)]
enum PrefixRead {
    Before(u64),
    Forward { end: u64, limit: u64 },
}

fn bound_pending_runner_calls(calls: &mut Map<String, Value>) {
    if calls.len() <= MAX_PENDING_RUNNER_CALLS {
        return;
    }
    let mut by_age: Vec<_> = std::mem::take(calls).into_iter().collect();
    // Older cursors stored only the name. Drop those unordered entries first.
    by_age.sort_unstable_by(|(left_id, left), (right_id, right)| {
        let age = |call: &Value| (call["ordinal"].as_u64(), call["part_index"].as_u64());
        age(left).cmp(&age(right)).then(left_id.cmp(right_id))
    });
    let evict = by_age.len() - MAX_PENDING_RUNNER_CALLS;
    calls.extend(by_age.into_iter().skip(evict));
}

#[async_trait]
impl ToolResultSource for RunnerSource<'_> {
    fn key(&self) -> String {
        self.source_key.clone()
    }

    async fn scan(&self, cursor: Value, limit: usize) -> Result<Scan, String> {
        let mut bytes_read = 0;
        self.scan_metered(cursor, limit, &mut bytes_read).await
    }
}

impl RunnerSource<'_> {
    /// Keep bytes read before an error or cancellation charged to the pass.
    pub async fn collect(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
        bytes_read: &mut u64,
    ) -> Result<(), String> {
        let cursor = load_cursor(store, &self.source_key)?.unwrap_or(Value::Null);
        let last_skipped = cursor["last_skipped_oversize_ordinal"].as_u64();
        let last_refused = cursor[LAST_SKIPPED_REFUSAL].as_u64();
        let last_held = cursor[REFUSED_HISTORY].clone();
        let scan = self.scan_metered(cursor, PASS_ROWS, bytes_read).await?;
        let skipped = scan.cursor["last_skipped_oversize_ordinal"]
            .as_u64()
            .filter(|&ordinal| scan.reset || Some(ordinal) != last_skipped);
        let refused = scan.cursor[LAST_SKIPPED_REFUSAL]
            .as_u64()
            .filter(|&ordinal| scan.reset || Some(ordinal) != last_refused);
        let held = scan.cursor[REFUSED_HISTORY]["from_ordinal"]
            .as_u64()
            .filter(|_| scan.cursor[REFUSED_HISTORY] != last_held);
        save_scan(store, &self.source_key, now, scan)?;
        if let Some(ordinal) = skipped {
            tracing::info!(source = %self.source_key, ordinal, "tool-result diagnostics skipped oversized history message");
        }
        if let Some(ordinal) = refused {
            tracing::warn!(source = %self.source_key, ordinal, error = SERVED_BYTES_CHANGED, "tool-result diagnostics skipped unreadable history message");
        }
        if let Some(from_ordinal) = held {
            tracing::warn!(source = %self.source_key, from_ordinal, error = SERVED_BYTES_CHANGED, "tool-result diagnostics paused until history changes; unreadable message ordinal could not be verified");
        }
        Ok(())
    }

    fn charge_reply(&self, reply: &Value, bytes_read: &mut u64) -> Result<(), String> {
        let size = serde_json::to_vec(reply)
            .map_err(|error| error.to_string())?
            .len() as u64;
        *bytes_read = bytes_read.saturating_add(size);
        if *bytes_read > self.max_bytes.min(PASS_BYTES) {
            return Err("history byte budget exceeded".into());
        }
        Ok(())
    }

    async fn read_head(&self, bytes_read: &mut u64) -> Result<Value, String> {
        let head = self
            .port
            .call("session.head", json!({}))
            .await
            .map_err(|error| error.code)?;
        self.charge_reply(&head, bytes_read)?;
        if !head.is_object() {
            return Err("history head is not an object".into());
        }
        Ok(head)
    }

    async fn read_history(&self, mut params: Value) -> (Result<Value, ErrorBody>, u64) {
        let mut limit = params["limit"].as_u64().unwrap();
        loop {
            let reply = self.port.call("session.history", params.clone()).await;
            if limit == 1
                || !matches!(&reply, Err(error) if error.code == SERVED_BYTES_CHANGED)
                || !params["before_ordinal"].is_null()
            {
                return (reply, limit);
            }
            // A refusal names the first bad message by ID, not ordinal.
            // Shrink the forward page from the same anchor (at most nine
            // retries) so good rows before it can still be read.
            limit = limit.div_ceil(2);
            params["limit"] = json!(limit);
        }
    }

    async fn refused_ordinal(
        &self,
        error: ErrorBody,
        from: u64,
        used_cursor: bool,
        max_bytes: u64,
        bytes_read: &mut u64,
    ) -> Result<Option<u64>, String> {
        if from == u64::MAX {
            return Ok(None);
        }
        // A singleton with a positive ordinal anchor can contain only that
        // entry. An opaque cursor or zero may land after a gap, so confirm the
        // same message ID at the exact ordinal before skipping it.
        if from > 0 && !used_cursor {
            return Ok(Some(from));
        }
        let Some(mid) = refused_mid(error) else {
            return Ok(None);
        };
        let ordinal = from.max(1);
        match self
            .port
            .call(
                "session.history",
                json!({"form": "display", "from_ordinal": ordinal, "limit": 1, "max_bytes": max_bytes}),
            )
            .await
        {
            Err(error) if error.code == SERVED_BYTES_CHANGED => {
                Ok((refused_mid(error).as_deref() == Some(mid.as_str())).then_some(ordinal))
            }
            Err(error) if error.code == "unknown_ordinal" => Ok(None),
            Err(error) => Err(error.code),
            Ok(page) => {
                self.charge_reply(&page, bytes_read)?;
                Ok(None)
            }
        }
    }

    async fn scan_metered(
        &self,
        mut cursor: Value,
        limit: usize,
        bytes_read: &mut u64,
    ) -> Result<Scan, String> {
        let mut rows = Vec::new();
        let mut remaining = limit.min(PASS_ROWS);
        let mut reset = false;
        if cursor.is_null() {
            // On the first scan, skip existing history and observe only results after this head.
            let head = self.read_head(bytes_read).await?;
            // While a runner is still taking in history the host already held (a
            // moved head's first import), `last_ordinal` grows toward the imported
            // end and isn't final. Seeding from it would read the rest of the old
            // history as new results, so leave the cursor unset and ask again next pass.
            // Any value counts as running; only a runner declaring the
            // `history_intake` describe group sends the member, and on one that
            // doesn't, `last_ordinal` is read as before.
            if head
                .get("history_intake")
                .is_some_and(|intake| !intake.is_null())
            {
                return Ok(Scan {
                    cursor: Value::Null,
                    rows,
                    bytes_read: *bytes_read,
                    reset,
                });
            }
            return Ok(Scan {
                cursor: cursor_at_head(&head)?,
                rows,
                bytes_read: *bytes_read,
                reset,
            });
        }
        if !cursor.is_object() {
            cursor = json!({});
        }
        if let Some(calls) = cursor.get_mut("calls").and_then(Value::as_object_mut) {
            bound_pending_runner_calls(calls);
        }
        if cursor[REFUSED_HISTORY]["from_ordinal"].as_u64().is_some() {
            let head = self.read_head(bytes_read).await?;
            let held = &cursor[REFUSED_HISTORY];
            if held["from_ordinal"] == cursor["next_ordinal"] && same_history(held, &head) {
                return Ok(Scan {
                    cursor,
                    rows,
                    bytes_read: *bytes_read,
                    reset,
                });
            }
            cursor.as_object_mut().unwrap().remove(REFUSED_HISTORY);
        }
        let mut prefix = None;
        let mut narrowed_limit = None;
        let mut probe_after_skip = false;
        let mut refused_skips = 0;
        let mut verified_skip = false;
        let mut page_attempts = 3;
        'read: while page_attempts > 0 {
            let bytes = self.max_bytes.min(PASS_BYTES).saturating_sub(*bytes_read);
            if remaining == 0 || bytes == 0 {
                break;
            }
            page_attempts -= 1;
            let from = cursor["next_ordinal"].as_u64().unwrap_or(0);
            // Once a skip is verified, keep the checkpoint and readable prefix even
            // if a later read fails. The next pass retries from that checkpoint.
            macro_rules! read_or_finish {
                ($result:expr) => {
                    match $result {
                        Ok(value) => value,
                        Err(error) if verified_skip => {
                            tracing::warn!(source = %self.source_key, from_ordinal = from, %error,
                                "tool-result diagnostics stopped after a history skip");
                            break 'read;
                        }
                        Err(error) => return Err(error.into()),
                    }
                };
            }
            let first = from.max(1);
            let page_limit = if probe_after_skip {
                1
            } else {
                (remaining.min(500) as u64).min(narrowed_limit.unwrap_or(500))
            };
            let max_bytes = bytes.min(1024 * 1024);
            let mut params = json!({
                "form": "display", "limit": page_limit, "max_bytes": max_bytes,
            });
            let mut used_cursor = false;
            if let Some(PrefixRead::Before(end)) = prefix {
                // The exclusive anchor excludes the oversized message. Distance is only
                // an upper bound on the number of entries we want from the backward page.
                params["before_ordinal"] = json!(end);
                params["limit"] = json!(page_limit.min(end - first));
            } else {
                if let Some(token) = cursor[RECOVERY_CURSOR].as_str() {
                    params["cursor"] = json!(token);
                    used_cursor = true;
                } else {
                    params["from_ordinal"] = json!(from);
                }
                if let Some(PrefixRead::Forward { limit, .. }) = prefix {
                    params["limit"] = json!(page_limit.min(limit));
                }
            }
            let requested_limit = params["limit"].as_u64().unwrap();
            let (reply, read_limit) = self.read_history(params).await;
            let narrowed = read_limit < requested_limit;
            let page = match reply {
                Ok(page) => page,
                Err(error)
                    if error.code == "unknown_ordinal"
                        || (used_cursor && error.code == "cursor_expired") =>
                {
                    // A revert can remove an ordinal or invalidate a cursor. An ordinal
                    // beyond the current head can also mean there is nothing new to read.
                    let head_reply = read_or_finish!(self.read_head(bytes_read).await);
                    let mut head = read_or_finish!(cursor_at_head(&head_reply));
                    if cursor["history_version"] == head["history_version"]
                        && cursor["incarnation"] == head["incarnation"]
                        && head["next_ordinal"]
                            .as_u64()
                            .is_some_and(|next| next <= from)
                    {
                        cursor.as_object_mut().unwrap().remove(RECOVERY_CURSOR);
                        break;
                    }
                    head["next_ordinal"] = json!(0);
                    cursor = head;
                    rows.clear();
                    reset = true;
                    prefix = None;
                    narrowed_limit = None;
                    probe_after_skip = false;
                    verified_skip = false;
                    continue;
                }
                Err(error) if error.code == SERVED_BYTES_CHANGED => {
                    if let Some(PrefixRead::Before(end)) = prefix {
                        // A backward page may include entries before our cursor.
                        // Only a forward singleton can prove the next row is bad.
                        prefix = Some(PrefixRead::Forward { end, limit: 1 });
                        continue;
                    }
                    let ordinal = read_or_finish!(
                        self.refused_ordinal(error, from, used_cursor, max_bytes, bytes_read)
                            .await
                    );
                    let head_reply = read_or_finish!(self.read_head(bytes_read).await);
                    let head = read_or_finish!(cursor_at_head(&head_reply));
                    if cursor.get("history_version").is_some() && !same_history(&cursor, &head) {
                        cursor = head;
                        cursor["next_ordinal"] = json!(0);
                        rows.clear();
                        reset = true;
                        prefix = None;
                        narrowed_limit = None;
                        probe_after_skip = false;
                        verified_skip = false;
                        continue;
                    }
                    if let Some(ordinal) = ordinal {
                        if let Some(version) = head.get("history_version") {
                            cursor["history_version"] = version.clone();
                            cursor["incarnation"] = head["incarnation"].clone();
                        }
                        cursor[LAST_SKIPPED_REFUSAL] = json!(ordinal);
                        checkpoint_history_skip(&mut cursor, ordinal);
                        remaining -= 1;
                        refused_skips += 1;
                        if refused_skips == MAX_REFUSED_HISTORY_SKIPS
                            || head["next_ordinal"]
                                .as_u64()
                                .is_some_and(|next| next <= ordinal + 1)
                        {
                            break;
                        }
                        // Charge skips to the row budget, leaving the page attempts
                        // available for readable history and recovery.
                        page_attempts += 1;
                        prefix = None;
                        narrowed_limit = None;
                        probe_after_skip = true;
                        verified_skip = true;
                        continue;
                    }
                    // Remember an ambiguous refusal without moving past any row.
                    // Recheck the head, not the refused page, on later passes.
                    if head["history_version"].is_null() {
                        read_or_finish!(Err::<(), _>(SERVED_BYTES_CHANGED));
                    }
                    cursor["next_ordinal"] = json!(from);
                    cursor[REFUSED_HISTORY] = json!({"from_ordinal": from,
                        "history_version": head["history_version"], "incarnation": head["incarnation"]});
                    break;
                }
                Err(error) if error.code == SEALED_HISTORY_NOT_REQUESTED => {
                    // The asked rows were closed into a sealed part since. They are
                    // older than anything this source still has to see, so it goes on
                    // behind them. This isn't the start of the chat.
                    let through = read_or_finish!(error
                        .detail
                        .as_ref()
                        .and_then(|detail| detail["through"]["ordinal"].as_u64())
                        .filter(|ordinal| (from..u64::MAX).contains(ordinal))
                        .ok_or(error.code.as_str()));
                    checkpoint_history_skip(&mut cursor, through);
                    prefix = None;
                    narrowed_limit = None;
                    probe_after_skip = false;
                    page_attempts += 1;
                    continue;
                }
                Err(error) if error.code == "reply_too_large" => {
                    // The route binds one session; the refusal may name it by a runner-local ID.
                    let subject = &error.detail.as_ref().unwrap_or(&Value::Null)["subject"];
                    let ordinal = read_or_finish!(subject["ordinal"]
                        .as_u64()
                        .filter(|&ordinal| {
                            subject["kind"] == "message" && (1..u64::MAX).contains(&ordinal)
                        })
                        .ok_or(error.code.as_str()));
                    let skip = match prefix {
                        None if ordinal > first => {
                            prefix = Some(PrefixRead::Before(ordinal));
                            continue;
                        }
                        Some(PrefixRead::Before(end)) if ordinal < first => end,
                        Some(PrefixRead::Before(end) | PrefixRead::Forward { end, .. })
                            if ordinal > end =>
                        {
                            read_or_finish!(Err(error.code))
                        }
                        _ if ordinal < first => read_or_finish!(Err(error.code)),
                        _ => ordinal,
                    };
                    // Save the skip before requesting another page so a later refusal
                    // cannot leave the cursor stuck on the unreadable message.
                    checkpoint_oversize(&mut cursor, skip);
                    break;
                }
                Err(error) => read_or_finish!(Err(error.code)),
            };
            read_or_finish!(self.charge_reply(&page, bytes_read));
            let version = page["history_version"].clone();
            let incarnation = page["incarnation"].clone();
            if cursor.get("history_version").is_some()
                && (cursor["history_version"] != version || cursor["incarnation"] != incarnation)
            {
                cursor = json!({"history_version": version, "incarnation": incarnation, "next_ordinal": 0});
                rows.clear();
                reset = true;
                prefix = None;
                narrowed_limit = None;
                probe_after_skip = false;
                verified_skip = false;
                continue;
            }
            let messages = read_or_finish!(page["messages"]
                .as_array()
                .ok_or("history missing messages"));
            cursor["history_version"] = version;
            cursor["incarnation"] = incarnation;
            let recovery = prefix.take();
            let before = match recovery {
                Some(PrefixRead::Before(end)) => Some(end),
                _ => None,
            };
            if let Some(end) = before {
                let reaches_start = messages
                    .first()
                    .and_then(|message| message["ordinal"].as_u64())
                    .is_some_and(|ordinal| ordinal <= first);
                if !reaches_start && !page["older"].is_null() {
                    // A capped backward page may omit the start. Read forward so tool
                    // calls precede their results, using a count known to be safe.
                    prefix = Some(PrefixRead::Forward {
                        end,
                        limit: (messages.len() as u64).max(1),
                    });
                    continue;
                }
            }
            let mut calls = cursor["calls"].as_object().cloned().unwrap_or_default();
            let mut next = from;
            let mut page_rows = Vec::new();
            for message in messages.iter().take(remaining) {
                let ordinal =
                    read_or_finish!(message["ordinal"].as_u64().ok_or("history missing ordinal"));
                if ordinal < from || before.is_some_and(|end| ordinal >= end) {
                    continue;
                }
                next = next.max(ordinal.saturating_add(1));
                remaining -= 1;
                for (index, part) in message["row"]["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    let call_id = part["tool_call_id"].as_str().unwrap_or("");
                    // A provider-run tool (such as OpenAI's hosted web search) never returns to
                    // the model as tool-result text, so its stored record isn't something the
                    // model read. Runners mark both parts; either mark is enough to skip the pair.
                    if part["provider_executed"] == true {
                        calls.remove(call_id);
                        continue;
                    }
                    if part["type"] == "tool_call" {
                        if let Some(name) = part["name"].as_str() {
                            calls.insert(
                                call_id.into(),
                                json!({
                                    "name": name, "ordinal": ordinal, "part_index": index,
                                }),
                            );
                        }
                    } else if part["type"] == "tool_result" {
                        if let Some(tool) = calls.remove(call_id).and_then(|call| {
                            call.as_str()
                                .or_else(|| call["name"].as_str())
                                .map(str::to_owned)
                        }) {
                            page_rows.push(ToolResultRow {
                                id: format!("{}:{index}", message["mid"].as_str().unwrap_or("")),
                                tool,
                                session_id: self.session_id.clone(),
                                time_ms: timestamp(&message["written_at"]),
                                text: text_parts(&part["content"]),
                            });
                        }
                    }
                }
            }
            // Commit the page only after all its ordinals have been validated.
            rows.extend(page_rows);
            // Only the newest unresolved calls cross page boundaries, never output text.
            bound_pending_runner_calls(&mut calls);
            cursor["calls"] = Value::Object(calls);
            if let Some(end) = before {
                checkpoint_oversize(&mut cursor, end);
                break;
            }
            cursor["next_ordinal"] = json!(next);
            if narrowed {
                narrowed_limit = Some(read_limit);
            }
            if narrowed
                || probe_after_skip
                || used_cursor
                || matches!(recovery, Some(PrefixRead::Forward { .. }))
            {
                // The next served ordinal need not be last + 1 after a revert.
                if let Some(token) = page["newer"].as_str().filter(|_| next != from) {
                    cursor[RECOVERY_CURSOR] = json!(token);
                } else {
                    cursor.as_object_mut().unwrap().remove(RECOVERY_CURSOR);
                }
            }
            probe_after_skip = false;
            if next == from || page["newer"].is_null() {
                break;
            }
        }
        Ok(Scan {
            cursor,
            rows,
            bytes_read: *bytes_read,
            reset,
        })
    }
}

fn checkpoint_oversize(cursor: &mut Value, ordinal: u64) {
    cursor["last_skipped_oversize_ordinal"] = json!(ordinal);
    checkpoint_history_skip(cursor, ordinal);
}

fn checkpoint_history_skip(cursor: &mut Value, ordinal: u64) {
    cursor["next_ordinal"] = json!(ordinal + 1);
    cursor.as_object_mut().unwrap().remove(RECOVERY_CURSOR);
}

fn refused_mid(error: ErrorBody) -> Option<String> {
    serde_json::from_value::<ServedBytesChangedDetail>(error.detail?)
        .ok()
        .map(|detail| detail.mid)
}

fn same_history(left: &Value, right: &Value) -> bool {
    left["history_version"] == right["history_version"]
        && left["incarnation"] == right["incarnation"]
}

fn cursor_at_head(head: &Value) -> Result<Value, String> {
    let next = match head.get("last_ordinal") {
        None | Some(Value::Null) => 0,
        Some(ordinal) => ordinal
            .as_u64()
            .ok_or("history head has invalid last ordinal")?
            .saturating_add(1),
    };
    let mut cursor = json!({"next_ordinal": next});
    // A session with no history may not have a snapshot identity yet.
    if next != 0 || !head["history_version"].is_null() || !head["incarnation"].is_null() {
        let version = head["history_version"]
            .as_u64()
            .ok_or("history head missing version")?;
        let incarnation = head["incarnation"]
            .as_str()
            .ok_or("history head missing incarnation")?;
        cursor["history_version"] = json!(version);
        cursor["incarnation"] = json!(incarnation);
    }
    Ok(cursor)
}

// These tools return caller-owned data, where JSON is a legitimate rendering.
const JSON_DATA_TOOLS: &[&str] = &["bash", "read", "read_json", "codemode", "todowrite"];
const MIN_DUMP_BYTES: usize = 200;

/// A provider error shown to the model as one JSON object carries its readable
/// message at the top level (`code` plus a non-empty `message`, with or without
/// `outcome`). It is an error reply the model can read, not an unreadable dump.
fn is_provider_error_envelope(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    object
        .get("code")
        .and_then(Value::as_str)
        .is_some_and(|code| !code.is_empty())
        && object
            .get("message")
            .and_then(Value::as_str)
            .is_some_and(|message| !message.trim().is_empty())
}

/// BROCA's tool-result intake uses the same rule as core's diagnostics collector;
/// keep the allowlist, byte floor and whole-JSON test alike in both programs.
pub fn is_json_dump(tool: &str, text: &str) -> bool {
    let text = text.trim();
    !JSON_DATA_TOOLS.contains(&tool)
        && text.len() >= MIN_DUMP_BYTES
        && serde_json::from_str::<Value>(text).is_ok_and(|value| match value {
            Value::Object(_) => !is_provider_error_envelope(&value),
            Value::Array(_) => true,
            Value::String(inner) => {
                serde_json::from_str::<Value>(&inner).is_ok_and(|inner| match &inner {
                    Value::Object(_) => !is_provider_error_envelope(&inner),
                    Value::Array(_) => true,
                    _ => false,
                })
            }
            _ => false,
        })
}

#[cfg(test)]
mod tests {
    mod runner_oversize;
    mod runner_refused_history;
    mod runner_sealed_history;

    use super::*;
    use crate::diagnostics_findings::tool_result_json_dumps as findings;
    use prefrontal_test_support::ScratchDir;

    fn store(root: &std::path::Path) -> AlfonsoCoreStore {
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "tool-result-diagnostics",
            root.join("core.db").to_string_lossy(),
        ))
        .unwrap()
    }

    fn dump() -> String {
        json!({"items": ["x".repeat(250)]}).to_string()
    }

    #[test]
    fn markdown_code_excerpt_with_escaped_json_is_not_a_dump() {
        let answer = format!(
            "The denial is constructed here:\n```rust\n{}\n```\n{}",
            r#"JsonText::new("{\"code\":\"denied\"}");"#.repeat(6),
            "The surrounding answer explains the error path. ".repeat(5),
        );
        assert!(answer.len() >= MIN_DUMP_BYTES);
        assert!(!is_json_dump("sidekick", &answer));
    }

    #[test]
    fn whole_json_and_json_encoded_object_or_array_are_dumps() {
        for value in [
            json!({"description": "evidence ".repeat(30)}),
            json!(["evidence ".repeat(30)]),
        ] {
            let text = value.to_string();
            assert!(is_json_dump("sidekick", &text));
            assert!(is_json_dump("sidekick", &json!(text).to_string()));
        }
    }

    #[test]
    fn provider_error_envelope_with_a_message_is_not_a_dump() {
        let with_outcome = json!({
            "outcome": "provider_error",
            "code": "tool_schema_changed",
            "message": format!("stale pin {}", "x".repeat(250)),
            "detail": {"tool": "browser_use"},
        })
        .to_string();
        assert!(with_outcome.len() >= MIN_DUMP_BYTES);
        assert!(!is_json_dump("browser_use", &with_outcome));
        assert!(!is_json_dump(
            "browser_use",
            &json!(with_outcome).to_string()
        ));

        let without_outcome = json!({
            "code": "tool_schema_changed",
            "message": format!("stale pin {}", "x".repeat(250)),
            "detail": {"tool": "browser_use"},
        })
        .to_string();
        assert!(without_outcome.len() >= MIN_DUMP_BYTES);
        assert!(!is_json_dump("browser_use", &without_outcome));

        let missing_message = json!({
            "outcome": "provider_error",
            "code": "tool_schema_changed",
            "detail": {"info": "x".repeat(250)},
        })
        .to_string();
        assert!(missing_message.len() >= MIN_DUMP_BYTES);
        assert!(is_json_dump("browser_use", &missing_message));

        let empty_message = json!({
            "code": "tool_schema_changed",
            "message": "   ",
            "detail": {"info": "x".repeat(250)},
        })
        .to_string();
        assert!(empty_message.len() >= MIN_DUMP_BYTES);
        assert!(is_json_dump("browser_use", &empty_message));

        assert!(is_json_dump("browser_use", &dump()));
    }

    #[test]
    fn json_dump_rule_matches_intake_boundaries() {
        for tool in JSON_DATA_TOOLS {
            assert!(!is_json_dump(tool, &dump()));
        }
        assert!(!is_json_dump("inbox", r#"{"items":[]}"#));
        assert!(is_json_dump("inbox", &format!(" \n{} \t", dump())));
        assert!(is_json_dump("inbox", &json!(["x".repeat(250)]).to_string()));
        assert!(!is_json_dump("inbox", &json!("x".repeat(250)).to_string()));
        let boundary = format!("{{\"x\":\"{}\"}}", "x".repeat(192));
        assert_eq!(boundary.len(), 200);
        assert!(is_json_dump("inbox", &boundary));
        assert!(is_json_dump(
            "inbox",
            &json!({"x": "🦀".repeat(48)}).to_string()
        ));
        assert!(!is_json_dump(
            "inbox",
            &json!({"x": "🦀".repeat(47)}).to_string()
        ));
        assert!(!is_json_dump(
            "inbox",
            &boundary.replace(&"x".repeat(192), &"x".repeat(191))
        ));
        let escaped = format!("prose {} {}", r#"{\""#, r#"\""#.repeat(9));
        assert!(!is_json_dump(
            "inbox",
            &format!("{escaped}{}", "x".repeat(200))
        ));
        assert!(!is_json_dump(
            "inbox",
            &format!(r#"prose {{\"{}{}"#, r#"\""#.repeat(8), "x".repeat(200))
        ));
        assert!(!is_json_dump(
            "inbox",
            &format!("quoted {} {}", r#"\""#.repeat(20), "x".repeat(200))
        ));
        assert!(
            !is_json_dump("inbox", &format!("1: {} {escaped}", "x".repeat(200))),
            "a code excerpt is not a whole JSON result"
        );
    }

    #[tokio::test]
    async fn thalamus_antigravity_tool_name_history_scan() {
        struct RecordedPort;

        #[async_trait]
        impl crate::runner_head::RunnerHeadPort for RecordedPort {
            async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
                assert_eq!(method, "session.history");
                assert_eq!(params["form"], "display");
                assert_eq!(params["from_ordinal"], 0);
                Ok(serde_json::from_slice(include_bytes!(
                    "../../../test-vectors/thalamus-antigravity-tool-name-v1/session-history.json"
                ))
                .unwrap())
            }
        }

        let source = RunnerSource {
            session_id: "recorded-session".into(),
            source_key: "runner:recorded".into(),
            port: &RecordedPort,
            max_bytes: PASS_BYTES,
        };
        let scan = source.scan(json!({}), PASS_ROWS).await.unwrap();
        assert_eq!(scan.cursor["next_ordinal"], 9);
        assert_eq!(scan.rows.len(), 2);
        assert_eq!(scan.rows[0].tool, "echo");
        assert_eq!(scan.rows[0].text, "ECHO_RECOVERED");
        assert_eq!(scan.rows[1].tool, "echo");
        assert_eq!(
            scan.rows[1].text,
            "Encountered error in tool execution: ECHO_FAILED"
        );
    }

    struct HistoryPort {
        messages: std::sync::Mutex<Vec<Value>>,
        generation: std::sync::Mutex<(u64, String)>,
        requests: std::sync::Mutex<Vec<Value>>,
        refuse: std::sync::atomic::AtomicBool,
        page_size: usize,
        intake: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl crate::runner_head::RunnerHeadPort for HistoryPort {
        async fn call(
            &self,
            method: &str,
            params: Value,
        ) -> Result<Value, subc_protocol::ErrorBody> {
            self.requests.lock().unwrap().push(params.clone());
            if self.refuse.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(subc_protocol::ErrorBody::new("unreachable", "offline"));
            }
            let (version, incarnation) = self.generation.lock().unwrap().clone();
            let messages = self.messages.lock().unwrap();
            if method == "session.head" {
                assert_eq!(params, json!({}));
                if messages.is_empty() {
                    return Ok(json!({}));
                }
                let mut head = json!({
                    "history_version": version, "incarnation": incarnation,
                    "last_ordinal": messages.last().map(|row| row["ordinal"].clone()),
                });
                if self.intake.load(std::sync::atomic::Ordering::Relaxed) {
                    head["history_intake"] = json!("running");
                }
                return Ok(head);
            }
            assert_eq!(method, "session.history");
            assert_eq!(params["form"], "display");
            assert!(params["max_bytes"].as_u64().unwrap() <= 1024 * 1024);
            let position = |ordinal| {
                messages
                    .iter()
                    .position(|row| row["ordinal"].as_u64() == Some(ordinal))
                    .ok_or_else(|| {
                        subc_protocol::ErrorBody::new(
                            "unknown_ordinal",
                            "The runner does not hold this ordinal.",
                        )
                    })
            };
            let limit = (params["limit"].as_u64().unwrap() as usize).min(self.page_size);
            let (start, end) = if let Some(before) = params["before_ordinal"].as_u64() {
                assert!(params.get("from_ordinal").is_none());
                assert!(params.get("cursor").is_none());
                let end = position(before)?;
                (end.saturating_sub(limit), end)
            } else {
                let start = if let Some(token) = params["cursor"].as_str() {
                    assert!(params.get("from_ordinal").is_none());
                    token
                        .strip_prefix("after-")
                        .and_then(|index| index.parse::<usize>().ok())
                        .filter(|&index| index <= messages.len())
                        .ok_or_else(|| subc_protocol::ErrorBody::new("cursor_expired", "expired"))?
                } else {
                    let from = params["from_ordinal"].as_u64().unwrap();
                    if from == 0 {
                        0
                    } else {
                        position(from)?
                    }
                };
                (start, (start + limit).min(messages.len()))
            };
            let mut page = json!({
                "history_version": version, "incarnation": incarnation,
                "messages": &messages[start..end],
            });
            if start > 0 {
                page["older"] = json!(format!("before-{start}"));
            }
            if end < messages.len() {
                page["newer"] = json!(format!("after-{end}"));
            }
            Ok(page)
        }
    }

    fn runner_history(existing: u64) -> HistoryPort {
        HistoryPort {
            messages: std::sync::Mutex::new(
                (1..=existing)
                    .map(|ordinal| json!({"ordinal": ordinal, "row": {"parts": []}}))
                    .collect(),
            ),
            generation: std::sync::Mutex::new((1, "first".into())),
            requests: Default::default(),
            refuse: Default::default(),
            page_size: 500,
            intake: Default::default(),
        }
    }

    fn runner_source(port: &HistoryPort) -> RunnerSource<'_> {
        RunnerSource {
            session_id: "runner-session".into(),
            source_key: "runner:test".into(),
            port,
            max_bytes: PASS_BYTES,
        }
    }

    fn dump_pair(ordinal: u64) -> [Value; 2] {
        [
            json!({"mid":format!("call-{ordinal}"), "ordinal":ordinal, "written_at":1000,
                "row":{"parts":[{"type":"tool_call", "tool_call_id":ordinal.to_string(), "name":"inbox"}]}}),
            json!({"mid":format!("result-{ordinal}"), "ordinal":ordinal + 1, "written_at":1001,
                "row":{"parts":[{"type":"tool_result", "tool_call_id":ordinal.to_string(),
                    "content":[{"type":"text", "text":dump()}]}]}}),
        ]
    }

    #[tokio::test]
    async fn runner_source_caught_up_at_unassigned_next_ordinal_keeps_its_cursor() {
        let port = runner_history(3);
        let source = runner_source(&port);
        let seeded = source.scan(Value::Null, 20).await.unwrap();
        assert_eq!(seeded.cursor["next_ordinal"], 4);

        let idle = source.scan(seeded.cursor.clone(), 20).await.unwrap();
        assert_eq!(idle.cursor, seeded.cursor);
        assert!(idle.rows.is_empty());
        assert!(!idle.reset);
        assert!(idle.bytes_read > 0, "the confirming head reply is charged");
        let requests = port.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1]["from_ordinal"], 4);
        assert_eq!(requests[2], json!({}));
    }

    #[tokio::test]
    async fn runner_source_keeps_new_tool_results_at_the_end_of_history() {
        let port = runner_history(3);
        let source = runner_source(&port);
        let seeded = source.scan(Value::Null, 20).await.unwrap();
        port.messages.lock().unwrap().extend(dump_pair(4));

        let scan = source.scan(seeded.cursor, 20).await.unwrap();
        assert_eq!(scan.rows.len(), 1);
        assert_eq!(scan.rows[0].id, "result-4:0");
        assert_eq!(scan.cursor["next_ordinal"], 6);
        let requests = port.requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "seed and one history page, no end probe");
        assert_eq!(requests[1]["from_ordinal"], 4);
    }

    #[tokio::test]
    async fn runner_source_bounds_pending_calls_oldest_first() {
        let port = runner_history(1);
        let source = runner_source(&port);
        let seeded = source.scan(Value::Null, 1).await.unwrap();
        let cap = MAX_PENDING_RUNNER_CALLS;
        // Put higher-numbered ids first so eviction must follow position, not id.
        let pending: Vec<_> = (0..=cap).rev().map(|id| {
            json!({"type": "tool_call", "tool_call_id": format!("pending-{id}"), "name": "search"})
        }).collect();
        let results: Vec<_> = ["2".into(), format!("pending-{cap}"), "pending-0".into()]
            .into_iter()
            .map(|id| json!({"type": "tool_result", "tool_call_id": id, "content": dump()}))
            .collect();
        port.messages.lock().unwrap().extend([
            dump_pair(2)[0].clone(),
            json!({"ordinal": 3, "row": {"parts": pending}}),
            json!({"mid": "results", "ordinal": 4, "row": {"parts": results}}),
        ]);

        let bounded = source.scan(seeded.cursor, 2).await.unwrap();
        assert_eq!(bounded.cursor["next_ordinal"], 4);
        let calls = bounded.cursor["calls"].as_object().unwrap();
        assert_eq!(calls.len(), cap);
        assert!(!calls.contains_key("2"));
        assert!(!calls.contains_key(&format!("pending-{cap}")));

        let next = source.scan(bounded.cursor, 1).await.unwrap();
        assert_eq!(next.rows.len(), 1);
        assert_eq!(next.rows[0].id, "results:2");
        assert_eq!(next.rows[0].tool, "search");
        assert_eq!(next.cursor["calls"].as_object().unwrap().len(), cap - 1);
    }

    #[tokio::test]
    async fn runner_source_trims_a_legacy_pending_map_even_when_caught_up() {
        let port = runner_history(3);
        let source = runner_source(&port);
        let mut cursor = source.scan(Value::Null, 1).await.unwrap().cursor;
        let calls = (0..=MAX_PENDING_RUNNER_CALLS)
            .map(|id| (format!("old-{id}"), json!("search")))
            .collect();
        cursor["calls"] = Value::Object(calls);
        let idle = source.scan(cursor, 1).await.unwrap();
        assert_eq!(idle.cursor["next_ordinal"], 4);
        assert_eq!(
            idle.cursor["calls"].as_object().unwrap().len(),
            MAX_PENDING_RUNNER_CALLS
        );

        let [_, mut result] = dump_pair(3);
        result["row"]["parts"][0]["tool_call_id"] = json!("old-1");
        port.messages.lock().unwrap().push(result);
        let next = source.scan(idle.cursor, 1).await.unwrap();
        assert_eq!(next.rows.len(), 1);
        assert_eq!(next.rows[0].tool, "search");
    }

    #[tokio::test]
    async fn runner_source_restarts_after_a_revert_below_its_cursor() {
        let port = runner_history(10);
        let source = runner_source(&port);
        let seeded = source.scan(Value::Null, 20).await.unwrap();
        assert_eq!(seeded.cursor["next_ordinal"], 11);
        {
            let mut messages = port.messages.lock().unwrap();
            messages.truncate(5);
            messages.extend(dump_pair(6));
        }
        port.generation.lock().unwrap().0 = 2;

        let scan = source.scan(seeded.cursor, 20).await.unwrap();
        assert!(scan.reset);
        assert_eq!(scan.rows.len(), 1);
        assert_eq!(scan.rows[0].id, "result-6:0");
        assert_eq!(scan.cursor["history_version"], 2);
        assert_eq!(scan.cursor["next_ordinal"], 8);
        let requests = port.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[1]["from_ordinal"], 11);
        assert_eq!(requests[2], json!({}));
        assert_eq!(requests[3]["from_ordinal"], 0);
    }

    #[tokio::test]
    async fn host_retry_waits_head_seeds_tool_result_history_at_the_same_boundary() {
        use crate::llm_runner_consumer::run_awaits_tests::host_retry_waits::{envelope, CAPTURES};

        struct CapturedHead(&'static [u8]);

        #[async_trait]
        impl crate::runner_head::RunnerHeadPort for CapturedHead {
            async fn call(
                &self,
                method: &str,
                params: Value,
            ) -> Result<Value, subc_protocol::ErrorBody> {
                assert_eq!(method, "session.head");
                assert_eq!(params, json!({}));
                Ok(cortexkit_role_llm_runner::wire::read_reply(&envelope(self.0)).unwrap())
            }
        }

        for capture in &CAPTURES {
            let port = CapturedHead(capture.head);
            let source = RunnerSource {
                session_id: capture.host.into(),
                source_key: capture.host.into(),
                port: &port,
                max_bytes: 4096,
            };
            let head: Value = serde_json::from_slice(capture.head).unwrap();
            let scan = source.scan(Value::Null, 10).await.unwrap();
            assert_eq!(
                scan.cursor,
                json!({
                    "next_ordinal": head["last_ordinal"].as_u64().unwrap() + 1,
                    "history_version": head["history_version"],
                    "incarnation": head["incarnation"],
                }),
                "{}",
                capture.host
            );
            assert!(scan.rows.is_empty(), "{}", capture.host);
            assert!(!scan.reset, "{}", capture.host);
        }
    }

    #[tokio::test]
    async fn pi_photo_display_history_diagnostics_scan() {
        let body: Value = serde_json::from_slice(include_bytes!(
            "../../../test-vectors/pi-photo-display-v2/history-display.json"
        ))
        .unwrap();
        let port = HistoryPort {
            messages: std::sync::Mutex::new(body["messages"].as_array().unwrap().clone()),
            generation: std::sync::Mutex::new((
                body["history_version"].as_u64().unwrap(),
                body["incarnation"].as_str().unwrap().into(),
            )),
            requests: Default::default(),
            refuse: Default::default(),
            page_size: 8,
            intake: Default::default(),
        };
        let source = RunnerSource {
            session_id: "sample".into(),
            source_key: "sample".into(),
            port: &port,
            max_bytes: PASS_BYTES,
        };
        let scan = source.scan(json!({"next_ordinal": 0}), 20).await.unwrap();
        assert!(scan.rows.is_empty());
        assert_eq!(scan.cursor["next_ordinal"], 4);
        assert_eq!(port.requests.lock().unwrap()[0]["form"], "display");
    }

    #[tokio::test]
    async fn broca_model_fallback_history_diagnostics_scan() {
        use crate::broca_model_fallback_samples as samples;
        for version in ["before", "after"] {
            let body = samples::body(version, "session-history.json");
            let port = HistoryPort {
                messages: std::sync::Mutex::new(body["messages"].as_array().unwrap().clone()),
                generation: std::sync::Mutex::new((
                    body["history_version"].as_u64().unwrap(),
                    body["incarnation"].as_str().unwrap().into(),
                )),
                requests: Default::default(),
                refuse: Default::default(),
                page_size: 8,
                intake: Default::default(),
            };
            let source = RunnerSource {
                session_id: "sample".into(),
                source_key: "sample".into(),
                port: &port,
                max_bytes: PASS_BYTES,
            };
            let scan = source.scan(json!({"next_ordinal": 0}), 20).await.unwrap();
            assert!(
                scan.rows.is_empty(),
                "text-only samples have no tool results"
            );
            assert_eq!(scan.cursor["next_ordinal"], 5);
            assert!(!scan.cursor.to_string().contains("model_fallback"));
        }
    }

    #[tokio::test]
    async fn recorded_host_frames_history_diagnostics_reads_only_the_tool_result() {
        for (raw, tool_result) in [
            (
                include_str!(
                    "../../../test-vectors/host-frames-v1/one-frame-2.1.331/display-entry.json"
                ),
                None,
            ),
            (
                include_str!(
                    "../../../test-vectors/host-frames-v1/two-frames-2.1.332/display-entry.json"
                ),
                Some("echo: hi"),
            ),
        ] {
            let entry = crate::test_support::steer_frame_claude_code::frame_json(raw);
            let ordinal = entry["ordinal"].as_u64().unwrap();
            let mid = entry["mid"].as_str().unwrap();
            let port = HistoryPort {
                messages: std::sync::Mutex::new(vec![entry.clone()]),
                generation: std::sync::Mutex::new((1, "host-frames-v1".into())),
                requests: Default::default(),
                refuse: Default::default(),
                page_size: 8,
                intake: Default::default(),
            };
            let source = RunnerSource {
                session_id: "sample".into(),
                source_key: "sample".into(),
                port: &port,
                max_bytes: PASS_BYTES,
            };
            // A diagnostics pass can have already seen the call on an earlier page.
            let scan = source
                .scan(
                    json!({"next_ordinal": ordinal, "calls": {
                        "toolu_standin_0002_0": "Bash"
                    }}),
                    20,
                )
                .await
                .unwrap();
            assert_eq!(scan.cursor["next_ordinal"], ordinal + 1, "{mid}");
            if let Some(text) = tool_result {
                let [row] = scan.rows.as_slice() else {
                    panic!("{mid}: expected only the tool result");
                };
                assert_eq!(row.id, format!("{mid}:0"));
                assert_eq!(row.tool, "Bash");
                assert_eq!(row.text, text);
                assert_eq!(row.time_ms, entry["written_at"].as_i64().unwrap());
                assert!(scan.cursor["calls"].as_object().unwrap().is_empty());
            } else {
                assert!(scan.rows.is_empty(), "{mid}: expected no tool results");
            }
        }
    }

    #[tokio::test]
    async fn runner_source_waits_for_a_running_history_intake_before_seeding() {
        let scratch = ScratchDir::new("runner-history-intake");
        let core = store(&scratch);
        let port = HistoryPort {
            messages: Default::default(),
            generation: std::sync::Mutex::new((1, "first".into())),
            requests: Default::default(),
            refuse: Default::default(),
            page_size: 8,
            intake: std::sync::atomic::AtomicBool::new(true),
        };
        // The import has committed only its oldest messages so far.
        port.messages.lock().unwrap().extend(dump_pair(0));
        let source = RunnerSource {
            session_id: "runner-session".into(),
            source_key: "runner:test".into(),
            port: &port,
            max_bytes: PASS_BYTES,
        };
        collect_source(&core, &source, 2000, 3).await.unwrap();
        let cursor = core
            .diagnostics_tool_cursor(&source.key())
            .unwrap()
            .unwrap();
        assert_eq!(cursor, "null", "no seed while the import is running");
        // The import finishes with more old history, then a new result arrives.
        port.messages.lock().unwrap().extend(dump_pair(2));
        port.intake
            .store(false, std::sync::atomic::Ordering::Relaxed);
        collect_source(&core, &source, 2000, 3).await.unwrap();
        let cursor: Value = serde_json::from_str(
            &core
                .diagnostics_tool_cursor(&source.key())
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(cursor["next_ordinal"], 4, "seeded after the whole import");
        port.messages.lock().unwrap().extend(dump_pair(4));
        collect_source(&core, &source, 2000, 3).await.unwrap();
        let found = findings(&core, 0).unwrap();
        assert_eq!(
            found[0]["count"], 1,
            "only the result after the import counts"
        );
    }

    #[tokio::test]
    async fn runner_source_starts_at_existing_session_end_and_finds_appends() {
        for existing in [true, false] {
            let scratch = ScratchDir::new("runner-imported-tool-dumps");
            let core = store(&scratch);
            let port = HistoryPort {
                messages: Default::default(),
                generation: std::sync::Mutex::new((1, "first".into())),
                requests: Default::default(),
                refuse: Default::default(),
                page_size: 1,
                intake: Default::default(),
            };
            if existing {
                port.messages.lock().unwrap().extend(dump_pair(9420));
            }
            let source = RunnerSource {
                session_id: "runner-session".into(),
                source_key: "runner:test".into(),
                port: &port,
                max_bytes: PASS_BYTES,
            };
            collect_source(&core, &source, 2000, 3).await.unwrap();
            assert!(findings(&core, 0).unwrap().is_empty());
            let cursor: Value = serde_json::from_str(
                &core
                    .diagnostics_tool_cursor(&source.key())
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            let next = if existing { 9422 } else { 0 };
            assert_eq!(cursor["next_ordinal"], next);
            if existing {
                assert_eq!(cursor["history_version"], 1);
                assert_eq!(cursor["incarnation"], "first");
            }
            assert_eq!(
                *port.requests.lock().unwrap(),
                vec![json!({})],
                "first observation reads only the head, not imported messages"
            );
            collect_source(&core, &source, 2000, 3).await.unwrap();
            assert!(findings(&core, 0).unwrap().is_empty());

            port.messages.lock().unwrap().extend(dump_pair(next));
            collect_source(&core, &source, 2000, 1).await.unwrap();
            assert!(findings(&core, 0).unwrap().is_empty());
            collect_source(&core, &source, 2000, 1).await.unwrap();
            assert_eq!(findings(&core, 0).unwrap()[0]["count"], 1);
            collect_source(&core, &source, 2000, 3).await.unwrap();
            assert_eq!(findings(&core, 0).unwrap()[0]["count"], 1);
        }
    }

    #[tokio::test]
    async fn runner_source_pairs_paged_results_and_resets_generation_cursors() {
        let scratch = ScratchDir::new("runner-tool-dumps");
        let core = store(&scratch);
        let mut messages = Vec::new();
        for (index, (tool, text)) in [
            ("inbox", dump()),
            ("bash", dump()),
            ("inbox", "{}".into()),
            ("inbox", dump()),
        ]
        .into_iter()
        .enumerate()
        {
            messages.push(json!({"mid":format!("call-{index}"), "ordinal": index * 2, "written_at": 1000,
                "row":{"parts":[{"type":"tool_call", "tool_call_id":index.to_string(), "name":tool}]}}));
            messages.push(json!({"mid":format!("result-{index}"), "ordinal": index * 2 + 1, "written_at": 1001 + index,
                "row":{"parts":[{"type":"tool_result", "tool_call_id":index.to_string(), "content":[
                    {"type":"text", "text":text}, {"type":"image", "data": dump()}
                ]}]}}));
        }
        let port = HistoryPort {
            messages: messages.into(),
            generation: std::sync::Mutex::new((1, "first".into())),
            requests: Default::default(),
            refuse: Default::default(),
            page_size: 2,
            intake: Default::default(),
        };
        let source = RunnerSource {
            session_id: "runner-session".into(),
            source_key: "runner:test".into(),
            port: &port,
            max_bytes: PASS_BYTES,
        };
        // This test exercises paging a session whose cursor is already established.
        core.diagnostics_save_tool_scan(&source.key(), r#"{"next_ordinal":0}"#, &[], 0, false)
            .unwrap();
        collect_source(&core, &source, 2000, 3).await.unwrap();
        assert_eq!(findings(&core, 0).unwrap()[0]["count"], 1);
        let cursor: Value = serde_json::from_str(
            &core
                .diagnostics_tool_cursor(&source.key())
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(cursor["next_ordinal"], 3);
        assert_eq!(
            cursor["calls"]["1"],
            json!({"name": "bash", "ordinal": 2, "part_index": 0}),
            "unresolved calls survive a page boundary without any result text"
        );
        collect_source(&core, &source, 2000, 3).await.unwrap();
        collect_source(&core, &source, 2000, 3).await.unwrap();
        let found = findings(&core, 0).unwrap();
        assert_eq!(found[0]["count"], 2);
        assert_eq!(found[0]["sessions"], 1);
        let cursor: Value = serde_json::from_str(
            &core
                .diagnostics_tool_cursor(&source.key())
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let empty = source.scan(cursor.clone(), 3).await.unwrap();
        assert!(empty.rows.is_empty());
        collect_source(&core, &source, 2000, 3).await.unwrap();
        assert_eq!(findings(&core, 0).unwrap(), found);
        for generation in [(2, "first"), (1, "replacement")] {
            *port.generation.lock().unwrap() = (generation.0, generation.1.into());
            let reset = source.scan(cursor.clone(), 3).await.unwrap();
            assert!(reset.reset);
            assert_eq!(reset.rows.len(), 1);
            assert_eq!(reset.cursor["next_ordinal"], 3);
        }
        port.refuse
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(collect_source(&core, &source, 2000, 3).await.is_err());
        let after: Value = serde_json::from_str(
            &core
                .diagnostics_tool_cursor(&source.key())
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            after, cursor,
            "a refused runner must not advance its cursor"
        );
        port.refuse
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let before = port.requests.lock().unwrap().len();
        let full = source
            .scan(json!({"next_ordinal":0}), PASS_ROWS)
            .await
            .unwrap();
        assert!(port.requests.lock().unwrap().len() - before <= 3);
        assert!(full.bytes_read <= PASS_BYTES);
        assert_eq!(
            full.cursor["next_ordinal"], 6,
            "three pages cap the pass even when more history is available"
        );
        let tiny = RunnerSource {
            max_bytes: 10,
            ..source
        };
        assert!(tiny.scan(Value::Null, PASS_ROWS).await.is_err());
    }

    #[tokio::test]
    async fn runner_source_skips_provider_run_tools_marked_on_either_part() {
        // OpenAI's hosted search, as OpenCode 2 stores it. The model never reads this record.
        let hosted = r#"{"action":{"type":"search","query":"prompt caching"},"sources":[{"type":"url","url":"https://developers.openai.com/api/docs/guides/prompt-caching"}],"status":"completed","id":"ws_0123456789abcdef0123456789abcdef0123456789abcdef"}"#;
        assert!(is_json_dump("web_search", hosted));
        let mut messages = Vec::new();
        // (call flag, result flag): marked on the call only, the result only, both, neither.
        for (index, (on_call, on_result)) in
            [(true, false), (false, true), (true, true), (false, false)]
                .into_iter()
                .enumerate()
        {
            let mut call =
                json!({"type":"tool_call", "tool_call_id":index.to_string(), "name":"web_search"});
            let mut result = json!({"type":"tool_result", "tool_call_id":index.to_string(),
                "content":[{"type":"text", "text":hosted}]});
            if on_call {
                call["provider_executed"] = json!(true);
            }
            if on_result {
                result["provider_executed"] = json!(true);
            }
            messages.push(
                json!({"mid":format!("call-{index}"), "ordinal": index * 2, "written_at": 1000,
                "row":{"parts":[call]}}),
            );
            messages.push(json!({"mid":format!("result-{index}"), "ordinal": index * 2 + 1, "written_at": 1001,
                "row":{"parts":[result]}}));
        }
        let port = HistoryPort {
            messages: messages.into(),
            generation: std::sync::Mutex::new((1, "first".into())),
            requests: Default::default(),
            refuse: Default::default(),
            page_size: 8,
            intake: Default::default(),
        };
        let source = RunnerSource {
            session_id: "runner-session".into(),
            source_key: "runner:hosted".into(),
            port: &port,
            max_bytes: PASS_BYTES,
        };
        let scan = source
            .scan(json!({"next_ordinal":0}), PASS_ROWS)
            .await
            .unwrap();
        // Only the unmarked pair is a tool result the model read as text.
        assert_eq!(
            scan.rows
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["result-3:0"]
        );
    }

    #[test]
    fn excerpts_are_neutralized_utf8_bounded_and_only_metadata_is_persisted() {
        let scratch = ScratchDir::new("tool-dump-excerpts");
        let core = store(&scratch);
        let text = format!("<\"`\n{}", "🦀".repeat(200));
        let preview = excerpt(&text);
        assert!(preview.len() <= 200);
        assert!(preview.starts_with("‹'' "));
        assert!(!preview.contains(['<', '"', '`', '\n']));
        let hits = [ToolDumpHit {
            event_id: "1".into(),
            tool: "inbox".into(),
            session_id: "s".into(),
            time_ms: 1000,
            excerpt: preview.clone(),
        }];
        core.diagnostics_save_tool_scan("fixture", "{}", &hits, 0, false)
            .unwrap();
        assert_eq!(core.diagnostics_tool_dumps(0).unwrap()[0].excerpt, preview);
        assert!(findings(&core, 1001).unwrap().is_empty());
        core.diagnostics_save_tool_scan("fixture", "{}", &[], 1001, false)
            .unwrap();
        assert!(core.diagnostics_tool_dumps(0).unwrap().is_empty());
    }
}
