use std::io::Write;
use std::time::Instant;

/// Emit one close-out diagnostic, including refusals and early returns.
pub struct SettlementTiming {
    action: &'static str,
    work_id: String,
    started: Instant,
    phase_started: Instant,
    phases: Vec<(&'static str, u128, u128)>,
    pub writer_wait: prefrontal_core_store::access_timing::WriterWaitTiming,
    phase_writer_wait: std::time::Duration,
    outcome: &'static str,
    succeeded: bool,
    finished: bool,
}

impl SettlementTiming {
    pub fn new(work_id: &str) -> Self {
        Self::for_action("settle", work_id)
    }

    pub fn for_action(action: &'static str, work_id: &str) -> Self {
        let started = Instant::now();
        Self {
            action,
            work_id: work_id.to_owned(),
            started,
            phase_started: started,
            phases: Vec::new(),
            writer_wait: Default::default(),
            phase_writer_wait: Default::default(),
            outcome: "error",
            succeeded: false,
            finished: false,
        }
    }

    pub fn silent() -> Self {
        let mut timing = Self::new("");
        timing.finished = true;
        timing
    }

    pub fn phase(&mut self, name: &'static str) {
        self.phase_at(name, Instant::now());
    }

    pub fn phase_at(&mut self, name: &'static str, now: Instant) {
        let writer_wait = self.writer_wait.elapsed();
        self.phases.push((
            name,
            now.duration_since(self.phase_started).as_millis(),
            writer_wait
                .saturating_sub(self.phase_writer_wait)
                .as_millis(),
        ));
        self.phase_started = now;
        self.phase_writer_wait = writer_wait;
    }

    pub fn succeed(&mut self) {
        self.succeeded = true;
        self.outcome = "success";
    }

    pub fn complete(&mut self, outcome: &'static str) {
        self.succeeded = outcome == "success";
        self.outcome = outcome;
    }

    pub fn item_id(&mut self, id: &str) {
        self.work_id = id.to_owned();
    }

    fn finish_to(&mut self, now: Instant, mut output: impl Write) {
        if self.finished {
            return;
        }
        self.finished = true;
        let total_ms = now.duration_since(self.started).as_millis();
        // A refused operation may not reach its next checkpoint. Include that
        // final interval rather than hiding the time spent after the last phase.
        self.phase_at(if self.succeeded { "reply" } else { "refusal" }, now);
        let phases = self
            .phases
            .iter()
            .map(|(name, elapsed, wait)| format!("{name}:{elapsed}(writer_wait_ms={wait})"))
            .collect::<Vec<_>>()
            .join(",");
        let _ = writeln!(
            output,
            "[{}] INFO: work close-out action={} id={} outcome={} elapsed_ms={total_ms} writer_wait_ms={} phases={phases}",
            prefrontal_core::MODULE_ID, self.action, self.work_id, self.outcome, self.writer_wait.elapsed().as_millis()
        );
    }
}

impl Drop for SettlementTiming {
    fn drop(&mut self) {
        self.finish_to(Instant::now(), std::io::stderr().lock());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn fast_success_emits_one_summary() {
        let mut timing = SettlementTiming::new("wi_fast");
        let start = timing.started;
        timing.phase_at("settlement_context", start + Duration::from_millis(2));
        timing.succeed();
        let mut output = Vec::new();
        timing.finish_to(start + Duration::from_millis(2000), &mut output);
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("INFO: work close-out action=settle id=wi_fast outcome=success elapsed_ms=2000 writer_wait_ms=0"), "{output}");
        assert!(
            output.contains("settlement_context:2(writer_wait_ms=0),reply:1998(writer_wait_ms=0)"),
            "{output}"
        );
    }

    #[test]
    fn slow_success_emits_one_summary_only() {
        let mut timing = SettlementTiming::new("wi_slow");
        let start = timing.started;
        timing.phase_at("settlement_context", start + Duration::from_millis(2));
        timing.phase_at("integration_head", start + Duration::from_millis(2));
        timing.succeed();
        let mut output = Vec::new();
        timing.finish_to(start + Duration::from_millis(2001), &mut output);
        timing.finish_to(start + Duration::from_millis(3000), &mut output);
        assert_eq!(String::from_utf8(output).unwrap(),
            prefrontal_core::module_name!("[", "] INFO: work close-out action=settle id=wi_slow outcome=success elapsed_ms=2001 writer_wait_ms=0 phases=settlement_context:2(writer_wait_ms=0),integration_head:0(writer_wait_ms=0),reply:1999(writer_wait_ms=0)\n"));
    }

    #[test]
    fn fast_refusal_after_context_emits_one_summary() {
        let mut timing = SettlementTiming::new("wi_refused");
        let start = timing.started;
        timing.phase_at("settlement_context", start + Duration::from_millis(2));
        let mut output = Vec::new();
        timing.finish_to(start + Duration::from_millis(3), &mut output);
        assert_eq!(String::from_utf8(output).unwrap(),
            prefrontal_core::module_name!("[", "] INFO: work close-out action=settle id=wi_refused outcome=error elapsed_ms=3 writer_wait_ms=0 phases=settlement_context:2(writer_wait_ms=0),refusal:1(writer_wait_ms=0)\n"));
    }

    #[test]
    fn fast_refusal_before_context_emits_summary() {
        let mut timing = SettlementTiming::new("wi_invalid");
        let start = timing.started;
        let mut output = Vec::new();
        timing.finish_to(start + Duration::from_millis(3), &mut output);
        assert_eq!(String::from_utf8(output).unwrap(), prefrontal_core::module_name!("[", "] INFO: work close-out action=settle id=wi_invalid outcome=error elapsed_ms=3 writer_wait_ms=0 phases=refusal:3(writer_wait_ms=0)\n"));
    }

    #[test]
    fn discard_summary_names_item_outcome_and_every_phase() {
        let mut timing = SettlementTiming::for_action("discard", "bg_execution");
        timing.item_id("wi_item");
        let start = timing.started;
        timing.phase_at("store_context", start + Duration::from_millis(7));
        timing.phase_at("internal_docs_copy", start + Duration::from_millis(9));
        timing.complete("refused");
        let mut output = Vec::new();
        timing.finish_to(start + Duration::from_millis(10), &mut output);
        timing.finish_to(start + Duration::from_millis(11), &mut output);
        assert_eq!(String::from_utf8(output).unwrap(), prefrontal_core::module_name!("[", "] INFO: work close-out action=discard id=wi_item outcome=refused elapsed_ms=10 writer_wait_ms=0 phases=store_context:7(writer_wait_ms=0),internal_docs_copy:2(writer_wait_ms=0),refusal:1(writer_wait_ms=0)\n"));
    }
}
