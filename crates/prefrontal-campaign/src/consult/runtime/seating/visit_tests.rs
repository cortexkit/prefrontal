use super::*;

impl CampaignService {
    pub async fn prepare_member_attempts_in_visit_for_test(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        member: &PanelMember,
        seat_count: usize,
        mut before_seat: impl FnMut(usize),
    ) -> Result<Vec<LlmAttemptRecord>, ManagerOpError> {
        let panel_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let mut preparation = SeatPreparation::new(snapshot, &panel_rounds);
        let mut attempts = Vec::new();
        for slot in 0..seat_count {
            before_seat(slot);
            attempts.push(
                self.prepare_member_attempt_in_visit(
                    ports.clone(),
                    &mut preparation,
                    slot,
                    member,
                    None,
                    1,
                    true,
                )
                .await?,
            );
        }
        Ok(attempts)
    }
}
