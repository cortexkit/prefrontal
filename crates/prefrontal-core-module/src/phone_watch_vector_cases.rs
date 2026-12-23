/// Keep the samples pinned even if a different module now serves the read.
const REQUIRED_VECTORS: &[(&str, &[&str])] = &[
    (
        "ask.watch_pending_for_user",
        &[
            "resync",
            "changes",
            "oversize-resync",
            "terminal",
            "without-residence",
            "desktop-delivery",
            "attachment-revised-twice",
            "attachment-partially-revised",
            "attachment-byte-change-then-retitle",
        ],
    ),
    (
        "fleet.status_watch",
        &[
            "resync",
            "changes",
            "split",
            "removed",
            "dnd-set",
            "dnd-clear",
            "dnd-move-hold-set",
            "dnd-move-hold-clear",
            "dnd-partial-expiry",
            "dnd-full-expiry",
            "pending-ask-without-residence",
            "degraded-resync",
            "degraded-changes",
            "recovered-changes",
            "waiting-modules-set",
            "waiting-modules-clear",
            "waiting-modules-unknown",
            "waiting-modules-known-empty",
        ],
    ),
    (
        "rooms.watch_for_user",
        &[
            "resync",
            "changes",
            "oversize-resync",
            "removed",
            "shared-room-after-mark-read",
        ],
    ),
    (
        "board.versions_watch",
        &["full", "changes", "error-entry", "refused-entry"],
    ),
    (
        "session.display_watch",
        &[
            "baseline",
            "incremental",
            "incremental-split",
            "expired-oversize",
        ],
    ),
    ("rooms.posts_watch", &["changes", "resync-oversize"]),
];

fn normalize_project_information_vector_roots(value: &mut Value, scratch: &str) {
    match value {
        Value::String(root) => {
            if let Some(suffix) = root.strip_prefix(scratch) {
                let suffix = if cfg!(windows) {
                    suffix.replace('\\', "/")
                } else {
                    suffix.to_owned()
                };
                *root = format!("/projects{suffix}");
            }
        }
        Value::Object(fields) => fields.values_mut().for_each(|value| {
            normalize_project_information_vector_roots(value, scratch)
        }),
        Value::Array(items) => items.iter_mut().for_each(|value| {
            normalize_project_information_vector_roots(value, scratch)
        }),
        _ => {}
    }
}
