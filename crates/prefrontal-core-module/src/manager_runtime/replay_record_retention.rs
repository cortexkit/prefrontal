//! Retention of the records that only serve replays: inbox acceptance receipts
//! and the phone-message replay metadata kept while a receipt exists, the
//! reply receipts that give a replayed `say` call or flow sink call its first
//! reply, and the receipts of keyed shared-room writes. The same pass also
//! deletes the owner-stall monitor's rows for runner
//! sessions and executions that nothing reads any more, finished runner
//! cleanup rows, settled Entorhinal session-end rows past thirty days,
//! mandatory room post rows behind their member's delivery cursor, approved
//! shared-room recipient rows that no seat still waits for, the per-post
//! records of room notices behind the same cursor, the session links of runs
//! whose attribution facts are gone, the receipts of messages settled thirty
//! days ago, and the self-diagnosis's excerpts of tool results past seven days.

use super::ManagerRuntime;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

impl ManagerRuntime {
    /// One retention pass over replay records, unowned stall rows and spent
    /// rows. Each store call is bounded and takes no writer when nothing is due.
    /// `receipts` false skips the inbox receipt prune for this pass.
    pub(super) fn prune_replay_records(&self, now: i64, receipts: bool) {
        // Before the phone messages: a phone message's row goes only once its
        // inbox item's receipt is gone, so this lets both go in one pass.
        match receipts
            .then(|| self.store.prune_scheduled_inbox_receipts(now))
            .unwrap_or(Ok(0))
        {
            Ok(count) if count > 0 => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass=inbox_receipts deleted={count} days=7")
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=inbox_receipts failed: {error}"
                )
            }
        }
        if let Err(error) = self.store.prune_phone_messages(now) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: phone-message retention failed: {error}");
        }
        if let Err(error) = self.store.prune_inbox_sent_copies(now) {
            eprintln!("pruning old inbox sent copies failed: {error}");
        }
        if let Err(error) = self.store.prune_inbox_finished_items(now) {
            eprintln!("pruning finished inbox items failed: {error}");
        }
        match self.store.prune_reply_receipts(now) {
            Ok(count) if count > 0 => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass=reply_receipts deleted={count} days=7")
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=reply_receipts failed: {error}"
                )
            }
        }
        match self.store.prune_room_hub_requests(now) {
            Ok(count) if count > 0 => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass=room_hub_requests deleted={count} days=7")
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=room_hub_requests failed: {error}"
                )
            }
        }
        match self.store.prune_unowned_stall_rows(now) {
            Ok(pruned) if pruned.total() > 0 => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=stall_rows runners={} seen_runs={} movements={} releases={} waits={}",
                pruned.runners, pruned.seen_runs, pruned.movements, pruned.releases, pruned.waits
            ),
            Ok(_) => {}
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: retention pass=stall_rows failed: {error}")
            }
        }
        for (table, result) in [
            (
                "chat_command_receipt",
                self.store.prune_chat_command_receipts(now),
            ),
            (
                "entorhinal_ephemeral_session",
                self.store.prune_settled_ephemeral_sessions(now),
            ),
            (
                "inbox_room_mandatory_post",
                self.store.prune_spent_room_mandatory_posts(now),
            ),
            (
                "room_hub_recipient",
                self.store.prune_spent_room_hub_recipients(now),
            ),
            (
                "inbox_fold_post",
                self.store.prune_spent_inbox_fold_posts(now),
            ),
            (
                "attribution_run_session",
                self.store.prune_spent_attribution_run_links(now),
            ),
            (
                "agent_delivery",
                self.store.prune_settled_agent_deliveries(now),
            ),
            (
                "diagnostics_tool_dump",
                self.store.prune_tool_dump_excerpts(now),
            ),
            (
                "runner_head_provider_absence",
                self.store.prune_legacy_core_provider_absences(now),
            ),
        ] {
            match result {
                Ok(count) if count > 0 => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] INFO: retention pass={table} deleted={count}"
                    )
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: retention pass={table} failed: {error}"
                    )
                }
            }
        }
    }
}
