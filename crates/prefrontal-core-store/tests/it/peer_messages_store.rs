//! Peer-message store tests. No test has two stores race for one directory: the
//! module is the only writer, so that race can't happen.

use prefrontal_core::peer_messages::store::{PeerMessageStore, PeerMessageStoreError};
use prefrontal_core::peer_messages::types::{EnqueueMessageInput, ListInboxInput};
use prefrontal_core_store::{
    dev_descriptor, AlfonsoCoreStore, PeerInboxRecipient, COUNT_INBOX_FOR_RECIPIENT_SQL,
    LIST_INBOX_FOR_RECIPIENT_SQL,
};
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static N: AtomicU64 = AtomicU64::new(0);

fn fresh_dir(label: &str) -> PathBuf {
    let n = N.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root()
        .join(format!("pm-{label}-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn open_store(db: &Path) -> AlfonsoCoreStore {
    let desc = dev_descriptor("prefrontal-core-pm-test", db.to_string_lossy().to_string());
    prefrontal_core_store::open_migrated_for_tests(&desc).expect("open prefrontal-core store")
}

fn fresh_store() -> (PathBuf, AlfonsoCoreStore) {
    let dir = fresh_dir("store");
    let db = dir.join("pm.db");
    let store = open_store(&db);
    (dir, store)
}

fn msg(send_id: &str, from_s: &str, to_s: &str, to_dir: &str) -> EnqueueMessageInput {
    EnqueueMessageInput {
        reply_to_pmid: None,
        one_way: false,
        send_id: Some(send_id.into()),
        from_name: "From".into(),
        from_session_id: from_s.into(),
        from_harness: None, // defaults to "opencode"
        to_name: "To".into(),
        to_session_id: to_s.into(),
        to_harness: None, // defaults to "opencode"
        to_directory: to_dir.into(),
        body: "body".into(),
        urgency: None,
        created_at: Some(1_767_225_600_000),
    }
}

fn pmid_for_send(store: &AlfonsoCoreStore, from_session_id: &str, send_id: &str) -> String {
    store
        .get_message_by_send_id("opencode", from_session_id, send_id)
        .unwrap()
        .expect("the send id must resolve to its minted message")
        .id
}

#[allow(clippy::too_many_arguments)]
fn insert_recipient_message(
    connection: &Connection,
    id: &str,
    to_session_id: Option<&str>,
    recipient_agent_id: Option<&str>,
    to_name: &str,
    created_at: i64,
    delivered_at: Option<i64>,
    discarded_at: Option<i64>,
) {
    connection
        .execute(
            "INSERT INTO peer_messages (id, from_name, from_session_id, from_harness, to_name, to_session_id, to_harness, to_directory, body, created_at, urgency, delivered_at, discarded_at, attempts, recipient_origin_dir, recipient_project_id, recipient_agent_id, recipient_project_id_provisional, recipient_project_id_provisional_since) VALUES (?1, 'Sender', 'ses-sender', 'opencode', ?2, ?3, 'opencode', '/recipient', ?1, ?4, 'medium', ?5, ?6, 0, '/recipient', 'project-recipient', ?7, 0, NULL)",
            params![
                id,
                to_name,
                to_session_id,
                created_at,
                delivered_at,
                discarded_at,
                recipient_agent_id,
            ],
        )
        .unwrap();
}

fn query_message_ids<P>(connection: &Connection, sql: &str, params: P) -> Vec<String>
where
    P: rusqlite::Params,
{
    connection
        .prepare(sql)
        .unwrap()
        .query_map(params, |row| row.get("id"))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

// The fixture uses a Unix symlink to give one directory two spellings.
#[cfg(unix)]
#[test]
fn symlinked_message_scope_requires_its_exact_retained_spelling() {
    use std::os::unix::fs::symlink;

    let scope_root = std::fs::canonicalize(fresh_dir("thalamus-specimen")).unwrap();
    let resolved = scope_root.join("thalamus");
    let alias = scope_root.join("ai-proxy");
    std::fs::create_dir(&resolved).unwrap();
    symlink(&resolved, &alias).unwrap();
    let (store_dir, store) = fresh_store();

    let pmid = {
        let input = &msg(
            "pm_thalamus",
            "ses_sender",
            "ses_thalamus",
            alias.to_string_lossy().as_ref(),
        );
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap()
    .id;
    let inbox = store
        .list_inbox(&ListInboxInput {
            to_session_id: "ses_thalamus".into(),
            to_directory: resolved.to_string_lossy().into_owned(),
            limit: None,
            offset: None,
        })
        .unwrap();

    assert!(inbox.messages.is_empty());
    assert_eq!(inbox.other_scope_count, 1);
    let exact_inbox = store
        .list_inbox(&ListInboxInput {
            to_session_id: "ses_thalamus".into(),
            to_directory: alias.to_string_lossy().into_owned(),
            limit: None,
            offset: None,
        })
        .unwrap();
    assert_eq!(exact_inbox.messages.len(), 1);
    assert_eq!(exact_inbox.messages[0].id, pmid);
    std::fs::remove_dir_all(store_dir).unwrap();
    std::fs::remove_dir_all(scope_root).unwrap();
}

// The fixture uses a Unix symlink to restore the old name after the rename.
#[cfg(unix)]
#[test]
fn a_later_directory_rename_does_not_rewrite_stored_inbox_scopes() {
    use std::os::unix::fs::symlink;

    let scope_root = std::fs::canonicalize(fresh_dir("queued-rename")).unwrap();
    let old_scope = scope_root.join("subc-federation");
    let new_scope = scope_root.join("callosum");
    std::fs::create_dir(&old_scope).unwrap();
    let (store_dir, store) = fresh_store();
    {
        let input = &msg(
            "pm_queued_rename",
            "ses_sender",
            "ses_callosum",
            old_scope.to_string_lossy().as_ref(),
        );
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();

    std::fs::rename(&old_scope, &new_scope).unwrap();
    symlink(&new_scope, &old_scope).unwrap();
    let new_scope_text = new_scope.to_string_lossy();

    let inbox = store
        .list_inbox(&ListInboxInput {
            to_session_id: "ses_callosum".into(),
            to_directory: new_scope_text.to_string(),
            limit: None,
            offset: None,
        })
        .unwrap();
    assert!(inbox.messages.is_empty());
    assert_eq!(inbox.other_scope_count, 1);
    drop(store);

    std::fs::remove_dir_all(store_dir).unwrap();
    std::fs::remove_dir_all(scope_root).unwrap();
}

#[test]
fn inbox_list_reports_messages_for_the_session_under_other_scopes() {
    let (dir, store) = fresh_store();
    let pmid_a = {
        let input = &msg("pm_scope_a", "ses_mc", "ses_shared", "/p/a");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap()
    .id;
    {
        let input = &msg("pm_scope_b", "ses_mc", "ses_shared", "/p/b");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();
    {
        let input = &msg("pm_other_session", "ses_mc", "ses_other", "/p/b");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();

    let inbox = store
        .list_inbox(&ListInboxInput {
            to_session_id: "ses_shared".into(),
            to_directory: "/p/a".into(),
            limit: None,
            offset: None,
        })
        .unwrap();

    assert_eq!(inbox.messages.len(), 1);
    assert_eq!(inbox.messages[0].id, pmid_a);
    assert_eq!(inbox.other_scope_count, 1);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn recipient_identity_union_pages_and_counts_only_addressed_rows() {
    let (dir, store) = fresh_store();
    let database = dir.join("pm.db");
    let connection = Connection::open(&database).unwrap();
    insert_recipient_message(
        &connection,
        "overlap",
        Some("ses-target"),
        Some("agent-target"),
        "Target",
        500,
        None,
        None,
    );
    insert_recipient_message(
        &connection,
        "discarded-overlap",
        Some("ses-target"),
        Some("agent-target"),
        "Target",
        600,
        None,
        Some(700),
    );
    insert_recipient_message(
        &connection,
        "session-only",
        Some("ses-target"),
        Some("agent-other"),
        "Target",
        400,
        None,
        None,
    );
    insert_recipient_message(
        &connection,
        "agent-only",
        Some("ses-other"),
        Some("agent-target"),
        "Other",
        300,
        None,
        None,
    );
    insert_recipient_message(
        &connection,
        "name-only",
        Some("ses-other"),
        Some("agent-other"),
        "Target",
        300,
        None,
        None,
    );
    insert_recipient_message(
        &connection,
        "legacy-exact",
        Some("ses-target"),
        None,
        "Target",
        200,
        None,
        None,
    );
    insert_recipient_message(
        &connection,
        "delivered-name-only",
        Some("ses-other"),
        Some("agent-other"),
        "Target",
        100,
        Some(150),
        None,
    );
    insert_recipient_message(
        &connection,
        "other-recipient",
        Some("ses-other"),
        Some("agent-other"),
        "Other",
        700,
        None,
        None,
    );
    connection
        .execute(
            "UPDATE peer_messages
             SET recipient_project_id = 'project-other',
                 recipient_origin_dir = '/other',
                 to_directory = '/other'
             WHERE id = 'session-only'",
            [],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE peer_messages
             SET recipient_project_id = 'project-previous', recipient_origin_dir = '/previous'
             WHERE id = 'agent-only'",
            [],
        )
        .unwrap();

    let recipient = PeerInboxRecipient {
        agent_id: "agent-target".into(),
        name: "Target".into(),
    };
    assert_eq!(
        store
            .count_inbox_for_recipient("ses-target", "project-recipient", &recipient)
            .unwrap(),
        3,
    );

    for (offset, expected) in [
        (0, &["overlap", "agent-only"][..]),
        (2, &["legacy-exact"]),
        (4, &[]),
    ] {
        let current_page = store
            .list_inbox_for_recipient(
                &ListInboxInput {
                    to_session_id: "ses-target".into(),
                    to_directory: "/recipient".into(),
                    limit: Some(2),
                    offset: Some(offset),
                },
                "project-recipient",
                &recipient,
            )
            .unwrap();
        assert_eq!(current_page.other_scope_count, 1);
        assert_eq!(current_page.other_scopes.len(), 1);
        assert_eq!(
            current_page.other_scopes[0].project_id.as_deref(),
            Some("project-previous")
        );
        assert_eq!(current_page.other_scopes[0].directory, "/previous");
        let current_ids = current_page
            .messages
            .into_iter()
            .map(|message| message.id)
            .collect::<Vec<_>>();
        assert_eq!(current_ids, expected, "page starting at offset {offset}");
    }

    let id = "session-only";
    let (session, project) = ("ses-target", "project-recipient");
    assert!(store
        .get_inbox_message_for_recipient(id, session, project, &recipient)
        .unwrap()
        .is_none());
    assert!(!store
        .mark_read_for_recipient(id, session, project, &recipient, 800)
        .unwrap());
    assert!(!store
        .discard_message_for_recipient(id, session, project, &recipient, 900)
        .unwrap());

    drop(connection);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn recipient_identity_union_requires_a_name_for_unstamped_rows() {
    let (dir, store) = fresh_store();
    let database = dir.join("pm.db");
    let connection = Connection::open(&database).unwrap();
    insert_recipient_message(
        &connection,
        "session-identity-only",
        Some("ses-only"),
        None,
        "Unrelated",
        200,
        None,
        None,
    );
    insert_recipient_message(
        &connection,
        "null-agent-other-session",
        Some("ses-other"),
        None,
        "Also unrelated",
        100,
        None,
        None,
    );

    let ids = query_message_ids(
        &connection,
        LIST_INBOX_FOR_RECIPIENT_SQL,
        params![
            "ses-only",
            Option::<&str>::None,
            Option::<&str>::None,
            "all",
            20,
            0,
        ],
    );
    let count = connection
        .query_row(
            COUNT_INBOX_FOR_RECIPIENT_SQL,
            params![
                "ses-only",
                Option::<&str>::None,
                Option::<&str>::None,
                "all"
            ],
            |row| row.get::<_, i64>(0),
        )
        .unwrap();
    assert!(ids.is_empty());
    assert_eq!(count, 0);

    drop(connection);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn inbox_read_and_discard_lifecycle() {
    let (dir, store) = fresh_store();
    let pmid = {
        let input = &msg("pm_inbox", "ses_mc", "ses_main", "/p/current");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap()
    .id;

    let inbox = store
        .list_inbox(&ListInboxInput {
            to_session_id: "ses_main".into(),
            to_directory: "/p/current".into(),
            limit: None,
            offset: None,
        })
        .unwrap();
    assert_eq!(inbox.messages.len(), 1);
    assert_eq!(store.count_inbox("ses_main", "/p/current").unwrap(), 1);
    assert!(store
        .get_inbox_message(&pmid, "ses_main", "/p/current")
        .unwrap()
        .is_some());

    assert!(store
        .mark_read(&pmid, Some("ses_main"), Some("/p/current"), now())
        .unwrap());
    assert!(!store
        .mark_read(&pmid, Some("ses_main"), Some("/p/current"), now() + 1)
        .unwrap());
    assert!(store.get_message(&pmid).unwrap().unwrap().read_at.is_some());

    assert!(store
        .discard_message(&pmid, "ses_main", "/p/current", now())
        .unwrap());
    assert_eq!(
        store
            .list_inbox(&ListInboxInput {
                to_session_id: "ses_main".into(),
                to_directory: "/p/current".into(),
                limit: None,
                offset: None,
            })
            .unwrap()
            .messages
            .len(),
        0
    );
    assert_eq!(store.count_inbox("ses_main", "/p/current").unwrap(), 0);
    // A discarded message is not visible via the inbox getter.
    assert!(store
        .get_inbox_message(&pmid, "ses_main", "/p/current")
        .unwrap()
        .is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn inbox_operations_require_both_session_and_directory() {
    let (dir, store) = fresh_store();
    for (id, to_directory) in [("pm_dir_a", "/p/a"), ("pm_dir_b", "/p/b")] {
        {
            let input = &msg(id, "ses_mc", "ses_shared", to_directory);
            store.enqueue_message_from_stamped_session(
                input,
                Some(
                    prefrontal_core_store::ProjectIdentitySnapshot::new(
                        input.to_directory.clone(),
                        "fixture-project",
                        false,
                        None,
                    )
                    .unwrap(),
                ),
            )
        }
        .unwrap();
    }

    let inbox_a = store
        .list_inbox(&ListInboxInput {
            to_session_id: "ses_shared".into(),
            to_directory: "/p/a".into(),
            limit: None,
            offset: None,
        })
        .unwrap();
    let pmid_a = pmid_for_send(&store, "ses_mc", "pm_dir_a");
    let pmid_b = pmid_for_send(&store, "ses_mc", "pm_dir_b");
    assert_eq!(
        inbox_a
            .messages
            .iter()
            .map(|message| message.id.as_str())
            .collect::<Vec<_>>(),
        vec![pmid_a.as_str()]
    );
    assert_eq!(store.count_inbox("ses_shared", "/p/a").unwrap(), 1);
    assert!(store
        .get_inbox_message(&pmid_b, "ses_shared", "/p/a")
        .unwrap()
        .is_none());
    assert!(!store
        .mark_read(&pmid_b, Some("ses_shared"), Some("/p/a"), now())
        .unwrap());
    assert!(!store
        .discard_message(&pmid_b, "ses_shared", "/p/a", now())
        .unwrap());
    assert!(store
        .get_inbox_message(&pmid_b, "ses_shared", "/p/b")
        .unwrap()
        .is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn message_harness_defaults_to_opencode_and_round_trips_explicit() {
    let (dir, store) = fresh_store();
    let m = {
        let input = &EnqueueMessageInput {
            reply_to_pmid: None,
            one_way: false,
            from_harness: Some("opencode".into()),
            to_harness: Some("codex".into()),
            ..msg("pm_xh", "ses_main", "ses_codex", "/p/codex")
        };
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();
    assert_eq!(m.from_harness, "opencode");
    assert_eq!(m.to_harness, "codex");
    let read_back = store.get_message(&m.id).unwrap().unwrap();
    assert_eq!(read_back.to_harness, "codex");
    // A message enqueued without harness fields defaults both to opencode.
    let d = {
        let input = &msg("pm_def", "ses_main", "ses_aft", "/p/aft");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();
    assert_eq!(d.from_harness, "opencode");
    assert_eq!(d.to_harness, "opencode");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn send_id_mints_a_peer_message_id_and_replays_only_its_original_message() {
    let (dir, store) = fresh_store();
    let send_id = "noop-cancel";
    let input = msg(send_id, "ses_meadow", "ses_ridge", "/projects/ridge");

    let first = {
        let input = &input;
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();
    let replay = {
        let input = &input;
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();

    assert!(
        first.id.strip_prefix("pm_").is_some_and(
            |suffix| !suffix.is_empty() && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        ),
        "the delivered id must be a minted pm_<hex> value"
    );
    assert_ne!(first.id, send_id, "a retry key is not message identity");
    assert_eq!(replay, first, "a retry returns the original minted message");
    let listed = test_list_messages(&store);
    assert_eq!(
        listed[0].id, first.id,
        "delivery and listing preserve the minted id"
    );
    assert_eq!(test_list_messages(&store).len(), 1);

    let different_send = {
        let input = &msg(
            "noop-cancel-second",
            "ses_meadow",
            "ses_ridge",
            "/projects/ridge",
        );
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();
    assert_ne!(
        different_send.id, first.id,
        "different retry keys mint new messages"
    );
    let other_sender = {
        let input = &msg(send_id, "ses_other_sender", "ses_ridge", "/projects/ridge");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();
    assert_ne!(
        other_sender.id, first.id,
        "retry keys are unique only within the sending session and harness"
    );
    assert_eq!(test_list_messages(&store).len(), 3);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn enqueue_rejects_hostile_caller_supplied_ids() {
    let (dir, store) = fresh_store();
    let error = {
        let input = &msg("pm\"><\nforged", "ses_mc", "ses_aft", "/p/aft");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .expect_err("markup and line breaks are invalid message IDs");
    assert_eq!(error, PeerMessageStoreError::InvalidMessageId);
    let _ = std::fs::remove_dir_all(&dir);
}

fn now() -> i64 {
    1_767_226_200_000
}

#[test]
fn mark_read_accepts_the_legacy_id_only_shape() {
    // Plugins that predate the scoped inbox wire send only the message id; until every
    // host restarts onto the new consumer, an id-only mark must still succeed.
    let (dir, store) = fresh_store();
    let pmid = {
        let input = &msg("pm_legacy_read", "ses_mc", "ses_recipient", "/p/r");
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap()
    .id;
    assert!(store.mark_read(&pmid, None, None, now()).unwrap());
    let settled = store.get_message(&pmid).unwrap().unwrap();
    assert!(settled.read_at.is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn one_way_enqueue_roundtrips_and_fences_replays() {
    let (_path, store) = fresh_store();
    let mut input = msg("one-way", "sender", "recipient", "/project");
    input.one_way = true;
    let message = {
        let input = &input;
        store.enqueue_message_from_stamped_session(
            input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
    }
    .unwrap();
    assert!(message.one_way);
    assert!(store.get_message(&message.id).unwrap().unwrap().one_way);
    assert_eq!(store.enqueue_message(&input).unwrap().id, message.id);
    input.one_way = false;
    assert!(store.enqueue_message(&input).is_err());
}

// Inspect the entire test database to keep no-write assertions honest without
// restoring an unscoped production read API.
fn test_list_messages(
    store: &prefrontal_core_store::AlfonsoCoreStore,
) -> Vec<prefrontal_core::peer_messages::types::PeerMessageRecord> {
    let ids = store
        .with_agent_identity_read(|conn, _| {
            let mut stmt = conn.prepare("SELECT id FROM peer_messages ORDER BY created_at ASC")?;
            let ids = stmt
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(ids)
        })
        .unwrap();
    ids.into_iter()
        .map(|id| store.get_message(&id).unwrap().unwrap())
        .collect()
}
