use super::*;

#[derive(Clone, Default)]
pub(super) struct RoomExtras {
    pub(super) hub: Option<Value>,
    pub(super) entries: Option<Value>,
    pub(super) expires_at: Option<Instant>,
}

impl RoomExtras {
    pub(super) fn take_from(value: &mut Value) -> Self {
        let Some(object) = value.as_object_mut() else {
            return Self::default();
        };
        Self {
            hub: object.remove("hub"),
            entries: object.remove("pending"),
            expires_at: None,
        }
    }

    pub(super) fn visible_changed(&self, delivered: &Self) -> bool {
        self.hub != delivered.hub || self.entries != delivered.entries
    }

    pub(super) fn attach(&self, mut notice: Value) -> Value {
        if let Some(entries) = &self.entries {
            notice["pending"] = entries.clone();
        }
        self.attach_hub(notice)
    }

    fn attach_hub(&self, mut notice: Value) -> Value {
        if let Some(hub) = &self.hub {
            notice["hub"] = hub.clone();
        }
        notice
    }

    pub(super) fn resync(&self, notice: Value) -> Value {
        if self.hub.is_some() {
            let with_hub = self.attach_hub(notice.clone());
            if encode(&with_hub).len() <= NOTICE_BOUND {
                return with_hub;
            }
        }
        notice
    }

    pub(super) fn resolve_expiry(
        &mut self,
        state: &CoreState,
    ) -> Result<(), crate::op_error::OpError> {
        use prefrontal_base::bus::time::now_ms;

        let rejected: Vec<_> = self
            .entries
            .iter()
            .filter_map(Value::as_array)
            .flatten()
            .filter(|entry| entry["state"] == "rejected")
            .filter_map(|entry| entry["eventId"].as_str())
            .collect();
        self.expires_at = if rejected.is_empty() {
            None
        } else {
            // Look up only the rejected entries the read saw. If already retired,
            // reevaluate now rather than leaving the client's copy in place.
            let deadline = state
                .store
                .room_pending_expiry(&rejected)
                .map_err(|error| crate::op_error::OpError {
                    detail: None,
                    code: error.code.as_str(),
                    message: error.message,
                    retry_after_ms: error.retry_after_ms,
                })?
                .unwrap_or_else(now_ms);
            Some(
                Instant::now()
                    + Duration::from_millis(deadline.saturating_sub(now_ms()).max(0) as u64),
            )
        };
        Ok(())
    }
}

/// `rooms.list_for_user` through `dispatch_room`, as `handle_request` calls it.
pub(super) fn room_list_read(
    state: &CoreState,
    route: Option<&RouteContext>,
    channel: u16,
    params: Value,
) -> Result<(Value, RoomExtras), crate::op_error::OpError> {
    let caller_directory = params
        .get("callerDirectory")
        .and_then(Value::as_str)
        .unwrap_or("");
    let last_route = (!caller_directory.is_empty())
        .then(|| crate::encode_room_last_route(channel, caller_directory));
    let route_root = route.and_then(|route| {
        route
            .caller_project_from_stamp_or_unstamped_route()
            .folder
            .map(std::path::Path::to_path_buf)
    });
    let value = crate::dispatch_room(
        crate::operations::Op::RoomsListForUser,
        params,
        &state.store,
        route_root.as_deref(),
        last_route,
    )?
    .value;
    split_extras(state, value)
}

/// Take the `hub` and `pending` fields out of a room read's reply, with when
/// the earliest rejected pending write expires.
pub(super) fn split_extras(
    state: &CoreState,
    mut value: Value,
) -> Result<(Value, RoomExtras), crate::op_error::OpError> {
    let mut extras = RoomExtras::take_from(&mut value);
    extras.resolve_expiry(state)?;
    Ok((value, extras))
}
