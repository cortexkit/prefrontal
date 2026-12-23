//! Boot-time upgrade step: the inbox families adopt the legacy notices they
//! left as effect intents before the scheduler's first pass.

use super::*;

impl ManagerRuntime {
    pub(super) fn adopt_legacy_inbox_notices(&self) -> Result<i64, String> {
        // Upgrade step: the families that moved to the inbox adopt the legacy
        // notices they left as effect intents, before any scheduler pass.
        match self.store.inbox_adopt_group_a(now_ms()) {
            Ok(report) if report.adopted + report.unresolved > 0 => eprintln!(
                "[inbox] adopted {} legacy notice(s); {} left with the effect path (no inbox parent)",
                report.adopted, report.unresolved
            ),
            Ok(_) => {}
            Err(error) => {
                return Err(format!("legacy notice adoption failed; scheduler stays off: {error}"));
            }
        }
        if let Err(error) = self.store.inbox_adopt_group_b(now_ms()) {
            return Err(format!(
                "ask-family adoption failed; scheduler stays off: {error}"
            ));
        }
        if let Err(error) = self.store.inbox_adopt_group_c(now_ms()) {
            return Err(format!(
                "peer adoption failed; scheduler stays off: {error}"
            ));
        }
        if let Err(error) = self.store.inbox_adopt_group_d(now_ms()) {
            return Err(format!(
                "room adoption failed; scheduler stays off: {error}"
            ));
        }
        if let Err(error) = self.store.inbox_adopt_group_e(now_ms()) {
            return Err(format!(
                "group (e) adoption failed; scheduler stays off: {error}"
            ));
        }
        if let Err(error) = self.store.inbox_adopt_group_f(now_ms()) {
            return Err(format!(
                "operational notice adoption failed; scheduler stays off: {error}"
            ));
        }
        if let Err(error) = self.work.recover_provider_consent_notice_items(now_ms()) {
            return Err(format!(
                "late consent FYI adoption failed; scheduler stays off: {}",
                error.message
            ));
        }
        Ok(now_ms())
    }
}
