//! The phone alerts of a question that left this computer with its Fonso.
//!
//! A phone takes an alert away only for the computer that sent it, so this one still
//! has to say so after the question is gone. The receipts of the alert become one
//! owed withdrawal per phone route, which waits in the queue of due pushes.

use super::push::{PUSH_RETRY_BASE_MS, PUSH_RETRY_CAP_MS};
use super::*;

/// How long a withdrawal is tried. After a week without a way to the phone, the alert
/// is left to the app, which clears it when it opens its list of questions.
const WITHDRAWAL_WINDOW_MS: i64 = 7 * 24 * 60 * 60_000;

/// The delivery key of the withdrawals that a departed question leaves behind.
pub fn departed_ask_key(ask: &str) -> String {
    format!("{ask}:departed")
}

/// Replace a question's receipts by the withdrawals of the alerts that are showing.
pub(crate) fn owe_departed_ask_withdrawals(
    conn: &Connection,
    ask: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let key = departed_ask_key(ask);
    conn.execute(
        "INSERT OR REPLACE INTO ask_push_delivery
           (ask_id,device,sent_at,kind,apns_status,delivery_key,device_fingerprint,device_name,retry_due_at)
         SELECT ask_id,device,?3,'ask_resolved','owed',?2,max(device_fingerprint),max(device_name),?3
         FROM ask_push_delivery
         WHERE ask_id=?1 AND kind IN ('delivery','thread_update') AND device_fingerprint IS NOT NULL
           AND (apns_status LIKE '200%' OR apns_status LIKE 'may_have_been_sent:%')
         GROUP BY ask_id,device",
        params![ask, key, now],
    )?;
    conn.execute(
        "DELETE FROM ask_push_delivery WHERE ask_id=?1 AND delivery_key IS NOT ?2",
        params![ask, key],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Withdraw an alert that reached a phone while its question was leaving.
    pub fn withdraw_departed_ask_alert(&self, ask: &str, now: i64) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            owe_departed_ask_withdrawals(&tx, ask, now)?;
            tx.commit()
        })
        .map_err(err)
    }

    /// Settle the withdrawals that were due at `now`: those for the phones in `retry`
    /// wait longer each time, from 30 seconds up to 15 minutes, and the rest are done.
    pub fn finish_departed_ask_withdrawals(
        &self,
        ask: &str,
        retry: &[String],
        now: i64,
    ) -> Result<(), AskStoreError> {
        let key = departed_ask_key(ask);
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for phone in retry {
                tx.execute(
                    "UPDATE ask_push_delivery SET retry_due_at=?4+min(?5,max(?6,?4-sent_at))
                     WHERE ask_id=?1 AND delivery_key=?2 AND device_fingerprint=?3
                       AND retry_due_at<=?4 AND ?4-sent_at<?7",
                    params![
                        ask,
                        key,
                        phone,
                        now,
                        PUSH_RETRY_CAP_MS,
                        PUSH_RETRY_BASE_MS,
                        WITHDRAWAL_WINDOW_MS
                    ],
                )?;
            }
            tx.execute(
                "DELETE FROM ask_push_delivery
                 WHERE ask_id=?1 AND delivery_key=?2 AND retry_due_at<=?3",
                params![ask, key, now],
            )?;
            tx.commit()
        })
        .map_err(err)
    }
}
