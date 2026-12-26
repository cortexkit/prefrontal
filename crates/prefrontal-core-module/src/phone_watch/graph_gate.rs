//! Skip work-graph rebuilds for commits that touch none of the graph's rows.
//!
//! Most commits that wake the work graph watch land in tables the whole fleet
//! shares (task progress and heartbeats, effect intents, attempts, asks).
//! Before rebuilding for such a wake, the watch reads the graph's input token
//! (`AlfonsoCoreStore::work_graph_input`), one read covering this graph's rows
//! in those tables, and skips the rebuild when the token matches the one taken
//! before the last build. A rebuild starts from the rows the token was read with.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core_store::work_graph_read::{GraphInput, ROW_SCOPED_INPUTS};

use serde_json::{json, Value};

use super::{
    blocking, encode, Watch, WatchOp, GRAPH_MIN_INTERVAL, NOTICE_BOUND, SNAPSHOT_MIN_INTERVAL,
};

/// The least time between two evaluations of a full-answer watch.
pub(super) fn min_interval(op: WatchOp) -> Duration {
    if op == WatchOp::WorkGraph {
        GRAPH_MIN_INTERVAL
    } else {
        SNAPSHOT_MIN_INTERVAL
    }
}

pub(super) struct GraphGate {
    graph: bool,
    /// The token read before the last successful build.
    held: Option<[u8; 32]>,
}

impl GraphGate {
    pub(super) fn new(op: WatchOp) -> Self {
        Self {
            graph: op == WatchOp::WorkGraph,
            held: None,
        }
    }

    /// `None` when this evaluation can skip its build: the watch has built
    /// before, every table the wake names is one the token covers, the token
    /// is unchanged, and no retry is due. Otherwise the rows to build from and
    /// the token to hand to [`Self::built`] once the build succeeds. Other
    /// watches always build.
    pub(super) async fn check(
        &self,
        w: &Watch,
        tables: &BTreeSet<String>,
        built_before: bool,
        retry_due: bool,
    ) -> Option<GraphInput> {
        if !self.graph {
            return Some(GraphInput::default());
        }
        // A caller the read would now refuse gets that refusal from the build.
        let Ok(params) = w.readmit() else {
            return Some(GraphInput::default());
        };
        let Some(id) = params["id"].as_str().map(|id| id.trim().to_owned()) else {
            return Some(GraphInput::default());
        };
        let store = Arc::clone(&w.state.store);
        // A failed read leaves the build to read the rows and report the failure.
        let input = blocking(move || store.work_graph_input(&id).ok())
            .await
            .flatten()
            .unwrap_or_default();
        let covered = built_before
            && !tables.is_empty()
            && tables
                .iter()
                .all(|table| ROW_SCOPED_INPUTS.contains(&table.as_str()));
        // A failed build may have been for a table not represented in the token.
        if !retry_due && covered && input.token.is_some() && input.token == self.held {
            return None;
        }
        Some(input)
    }

    /// Record the token read before a build that succeeded.
    pub(super) fn built<T>(&mut self, token: Option<[u8; 32]>, answer: T) -> T {
        self.held = token;
        answer
    }
}

/// Keep full read bodies intact inside a tagged frame. Large answers use a
/// digest hint so the app can fetch the read without overflowing the relay.
pub(super) fn snapshot_frame(answer: Value, prior: Option<&str>) -> Option<(String, Vec<u8>)> {
    snapshot_frame_with(&answer, prior, wrap_snapshot)
}

pub(super) fn snapshot_frame_with(
    answer: &Value,
    prior: Option<&str>,
    wrap: impl FnOnce(Vec<u8>, &str) -> Vec<u8>,
) -> Option<(String, Vec<u8>)> {
    use sha2::{Digest, Sha256};
    let answer = encode(answer);
    let digest = format!("{:x}", Sha256::digest(&answer));
    if prior == Some(digest.as_str()) {
        return None;
    }
    let body = if answer.len() <= NOTICE_BOUND - SNAPSHOT_OVERHEAD {
        wrap(answer, &digest)
    } else {
        encode(&json!({"frame": "hint", "digest": digest}))
    };
    Some((digest, body))
}

// Match the key order of the JSON Value wrapper. The digest is 64 ASCII hex
// digits, and the already encoded body needs no additional quoting.
const BODY_PREFIX: &[u8] = b"{\"body\":";
const DIGEST_PREFIX: &[u8] = b",\"digest\":\"";
const FRAME_SUFFIX: &[u8] = b"\",\"frame\":\"snapshot\"}";
const SNAPSHOT_OVERHEAD: usize = BODY_PREFIX.len() + DIGEST_PREFIX.len() + 64 + FRAME_SUFFIX.len();

fn wrap_snapshot(answer: Vec<u8>, digest: &str) -> Vec<u8> {
    let mut frame = Vec::with_capacity(answer.len() + SNAPSHOT_OVERHEAD);
    for bytes in [
        BODY_PREFIX,
        &answer,
        DIGEST_PREFIX,
        digest.as_bytes(),
        FRAME_SUFFIX,
    ] {
        frame.extend_from_slice(bytes);
    }
    frame
}
