# Entorhinal Mail assignment replies

Byte-for-byte served recordings from Entorhinal's `mail-assignments-v1` sample set (`shared-ento-samples/mail-assignments-v1`), taken from `ProjectsHandler::handle_served_request`:

- `active.json`: complete current snapshot with two active assignments.
- `active-page-1.json`, `active-page-2.json`: the same current snapshot in two pages, with matching log and residence revisions and a structured cursor.
- `active-refused-direct.json`, `active-refused-scoped.json`: `caller_forbidden` replies for an unrecognized direct caller and a scoped Basal caller respectively.
