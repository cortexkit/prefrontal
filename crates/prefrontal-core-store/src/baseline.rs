//! The schema baseline that replaced the store's migration history.
//!
//! The store keeps one migration lineage per namespace in
//! `cortexkit_schema_version`. The migrations that built the schema up to the
//! baseline are gone. A new store runs one generated SQL file instead,
//! `migrations/000_baseline.sql`, which creates the schema, the seeded rows
//! and the per-namespace version rows that a store built through that history
//! had, then records [`NAMESPACE`] version [`VERSION`].
//!
//! A store that reached those versions through the history before this build
//! is only marked with that version row. A store below them is refused,
//! because this build no longer carries the migrations that would upgrade it.
//!
//! A migration written after the baseline adds the next version to its
//! namespace and is listed in [`AFTER`]. [`migrate_after`] runs that list
//! right after the baseline check. A migration that needs a Rust step or a
//! foreign-keys-off rebuild may instead have its own call in the open, but is
//! still listed in [`AFTER`]: the list is what lets [`classify`] refuse a
//! store that a newer build migrated further (a binary rollback), and the
//! migration runner refuses a namespace migrated at open that it omits.

use crate::foreign_keys::MigratingStore;
use crate::CoreStoreError;
use cortexkit_store::Migration;
use rusqlite::{params, Connection};
use std::collections::BTreeMap;

pub mod snapshot;
#[cfg(test)]
mod tests;

/// The namespace whose version row records that a store is at, or past, the
/// baseline.
pub const NAMESPACE: &str = "baseline";
/// The baseline's version in [`NAMESPACE`].
pub const VERSION: u32 = 1;
/// The generated baseline, applied as [`NAMESPACE`] version [`VERSION`].
pub const SQL: &str = include_str!("../migrations/000_baseline.sql");
/// Each namespace's version in the baseline, one `namespace version` per line.
pub const VERSIONS: &str = include_str!("../migrations/000_baseline_versions.txt");
/// The migration history the baseline was generated from. A store below the
/// baseline must first be opened by a build that still carries that history.
pub const SOURCE: &str =
    "the namespace migration chains as of commit daf537aab6, whose last file is 890_antigravity_head_harness.sql";

/// Migrations added after the baseline, by namespace, in the order the open
/// runs them. Each list holds only versions above the namespace's baseline
/// version.
pub const AFTER: &[(&str, &[Migration])] = &[
    (
        "ask",
        &[
            Migration {
                version: 54,
                statements: include_str!("../migrations/891_ask_user_retention_exclusion.sql"),
            },
            Migration {
                version: 55,
                statements: include_str!("../migrations/896_ask_head_user_list_index.sql"),
            },
        ],
    ),
    (
        "flow_packages",
        &[Migration {
            version: 10,
            statements: include_str!("../migrations/892_flow_instance_conflict_resend.sql"),
        }],
    ),
    (
        "inbox_receipt_prune_floor",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/893_inbox_receipt_prune_floor.sql"),
        }],
    ),
    (
        "agent_move",
        &[
            Migration {
                version: 16,
                statements: include_str!("../migrations/894_agent_move_source_scope.sql"),
            },
            Migration {
                version: 17,
                statements: include_str!("../migrations/959_agent_move_private_files.sql"),
            },
        ],
    ),
    (
        "agent_configuration",
        &[
            Migration {
                version: 16,
                statements: include_str!("../migrations/895_agent_autonomy_level.sql"),
            },
            Migration {
                version: 17,
                statements: include_str!("../migrations/912_hire_start_failure_detail.sql"),
            },
        ],
    ),
    (
        "head_catalog_hold",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/897_head_catalog_hold.sql"),
        }],
    ),
    (
        "consult",
        &[Migration {
            version: 107,
            statements: include_str!("../migrations/898_switched_head_consults.sql"),
        }],
    ),
    (
        "runner_head",
        &[
            Migration {
                version: 28,
                statements: include_str!("../migrations/899_sealed_harness_switch.sql"),
            },
            Migration {
                version: 29,
                statements: include_str!("../migrations/933_runner_head_plan_persona.sql"),
            },
            Migration {
                version: 30,
                statements: include_str!("../migrations/967_harness_switch_first_send_attempt.sql"),
            },
        ],
    ),
    (
        "agent_ability_flow",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/900_agent_ability_flow.sql"),
        }],
    ),
    (
        "runner_session_release",
        &[
            Migration {
                version: 6,
                statements: include_str!("../migrations/901_history_part_release.sql"),
            },
            Migration {
                version: 7,
                statements: include_str!("../migrations/925_sealed_part_registration.sql"),
            },
        ],
    ),
    (
        "stored_work_ownership",
        &[Migration {
            version: 4,
            statements: include_str!("../migrations/902_session_owner_by_session.sql"),
        }],
    ),
    (
        "unshipped_work_told",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/903_unshipped_work_told.sql"),
        }],
    ),
    (
        "plugin_access_notice",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/904_plugin_access_notice.sql"),
        }],
    ),
    (
        "flows",
        &[Migration {
            version: 20,
            statements: include_str!("../migrations/905_flow_room_post_event.sql"),
        }],
    ),
    (
        "private_persona",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/906_private_persona_renewed.sql"),
        }],
    ),
    (
        crate::inbox::restart_cut::NAMESPACE,
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/907_runner_head_restart_prompt.sql"),
        }],
    ),
    (
        crate::worker_prompt::NAMESPACE,
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/909_worker_prompt.sql"),
        }],
    ),
    (
        "payload_archive",
        &[Migration {
            version: 9,
            statements: include_str!("../migrations/910_finished_task_texts_deleted.sql"),
        }],
    ),
    (
        "room_hub",
        &[
            Migration {
                version: 20,
                statements: include_str!("../migrations/911_room_hub_told.sql"),
            },
            Migration {
                version: 21,
                statements: include_str!("../migrations/931_room_hub_numbers.sql"),
            },
        ],
    ),
    (
        crate::module_hook_permission::NAMESPACE,
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/913_module_hook_permission.sql"),
        }],
    ),
    (
        crate::run_scope::NAMESPACE,
        &[Migration {
            version: 7,
            statements: include_str!("../migrations/915_codemode_program_hooks.sql"),
        }],
    ),
    (
        "quick_sessions",
        &[
            Migration {
                version: 3,
                statements: include_str!("../migrations/916_quick_sessions_own_folder.sql"),
            },
            Migration {
                version: 4,
                statements: include_str!("../migrations/920_quick_sessions_activity.sql"),
            },
            Migration {
                version: 5,
                statements: include_str!("../migrations/926_quick_session_turn_failure.sql"),
            },
            Migration {
                version: 6,
                statements: include_str!("../migrations/929_quick_session_receipts.sql"),
            },
            Migration {
                version: 7,
                statements: include_str!("../migrations/943_quick_session_restore_folder.sql"),
            },
            Migration {
                version: 8,
                statements: include_str!("../migrations/953_quick_session_restore_epoch.sql"),
            },
            Migration {
                version: 9,
                statements: include_str!("../migrations/964_restore_quick_sessions.sql"),
            },
            Migration {
                version: 10,
                statements: include_str!("../migrations/966_quick_session_person_title.sql"),
            },
        ],
    ),
    (
        "artifact",
        &[Migration {
            version: 5,
            statements: include_str!("../migrations/917_artifact_image_dimensions.sql"),
        }],
    ),
    (
        crate::session_description::NAMESPACE,
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/918_session_description.sql"),
        }],
    ),
    (
        "push_phone_note",
        &[
            Migration {
                version: 1,
                statements: include_str!("../migrations/919_push_phone_note.sql"),
            },
            Migration {
                version: 2,
                statements: include_str!("../migrations/923_push_phone_secret_id.sql"),
            },
        ],
    ),
    (
        "dead_store_tables",
        &[
            Migration {
                version: 3,
                statements: include_str!("../migrations/921_retired_conversion_tables.sql"),
            },
            Migration {
                version: 4,
                statements: include_str!("../migrations/922_finished_conversions.sql"),
            },
            Migration {
                version: 5,
                statements: include_str!(
                    "../migrations/928_retired_campaign_report_and_room_audit.sql"
                ),
            },
            Migration {
                version: 6,
                statements: include_str!("../migrations/944_retired_inbox_and_startup_objects.sql"),
            },
        ],
    ),
    (
        "import_run",
        &[Migration {
            version: 4,
            statements: include_str!("../migrations/924_import_run_converting.sql"),
        }],
    ),
    (
        "worker_control",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/932_worker_control_actor.sql"),
        }],
    ),
    (
        "inbox_move_hold_set_at",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/934_inbox_move_hold_set_at.sql"),
        }],
    ),
    (
        "runner_head_move_wait",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/935_runner_head_move_wait.sql"),
        }],
    ),
    (
        "bus_reader_position",
        &[
            Migration {
                version: 1,
                statements: include_str!("../migrations/936_bus_reader_position.sql"),
            },
            Migration {
                version: 2,
                statements: include_str!("../migrations/941_bus_reader_rewind.sql"),
            },
        ],
    ),
    (
        "runner_head_session_hold",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/937_runner_head_session_hold.sql"),
        }],
    ),
    (
        "flow_template_instance_optional_expiry",
        &[Migration {
            version: 1,
            statements: include_str!(
                "../migrations/938_flow_template_instance_optional_expiry.sql"
            ),
        }],
    ),
    (
        "imported_chat_adoption",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/939_imported_chat_adoption.sql"),
        }],
    ),
    (
        "inbox_move_hold_person",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/940_inbox_move_hold_person.sql"),
        }],
    ),
    (
        "replaced_computer",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/942_replaced_computer.sql"),
        }],
    ),
    (
        "user_notice",
        &[
            Migration {
                version: 12,
                statements: include_str!("../migrations/945_user_notice_words.sql"),
            },
            Migration {
                version: 13,
                statements: include_str!("../migrations/951_user_notice_push.sql"),
            },
        ],
    ),
    (
        "chat_commands",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/946_chat_commands.sql"),
        }],
    ),
    (
        "folder_change",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/947_folder_change.sql"),
        }],
    ),
    (
        "persona_release_notes",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/949_persona_release_notes.sql"),
        }],
    ),
    (
        "ask_frozen_countdown",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/950_ask_frozen_countdown.sql"),
        }],
    ),
    (
        "room_hub_mention_coverage",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/952_room_hub_mention_coverage.sql"),
        }],
    ),
    (
        "delivery_capture",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/957_delivery_capture.sql"),
        }],
    ),
    (
        "accepted_before",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/960_accepted_before.sql"),
        }],
    ),
    (
        "ask_open_again",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/961_ask_open_again.sql"),
        }],
    ),
    (
        "ask_review_news",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/962_ask_review_news.sql"),
        }],
    ),
    (
        "mail_notice",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/963_mail_notice.sql"),
        }],
    ),
    (
        "work_score",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/965_work_score.sql"),
        }],
    ),
    (
        crate::fed_handoff::RETENTION_NAMESPACE,
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/968_fed_handoff_retention.sql"),
        }],
    ),
    (
        "agent_tool_choice",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/969_agent_tool_choice.sql"),
        }],
    ),
    (
        "entorhinal_registration_revision",
        &[Migration {
            version: 1,
            statements: include_str!("../migrations/970_entorhinal_registration_revision.sql"),
        }],
    ),
];

/// A namespace whose recorded version differs from what this build expects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub namespace: String,
    /// The highest version the store records; 0 when it records none.
    pub recorded: u32,
    /// The baseline's version, or for a store past it, the highest version
    /// this build knows.
    pub baseline: u32,
}

/// Where a store stands relative to the baseline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// No schema and no recorded migrations: the baseline creates both.
    Fresh,
    /// The baseline's own version row is present and no namespace is past
    /// the versions this build knows.
    Marked,
    /// Every namespace is at its baseline version, but the store predates the
    /// baseline's own version row.
    AtBaseline,
    /// At least one namespace is below its baseline version.
    Behind(Vec<Mismatch>),
    /// A namespace is past the versions this build knows: a newer build
    /// migrated the store.
    Ahead(Vec<Mismatch>),
}

/// Each namespace's baseline version, read from [`VERSIONS`].
pub fn versions() -> BTreeMap<&'static str, u32> {
    VERSIONS
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let (namespace, version) = line
                .split_once(' ')
                .unwrap_or_else(|| panic!("baseline version line without a version: {line}"));
            let version = version
                .trim()
                .parse()
                .unwrap_or_else(|_| panic!("baseline version line with a bad version: {line}"));
            (namespace, version)
        })
        .collect()
}

/// Whether `namespace` may migrate at open: the baseline itself or a
/// namespace listed in [`AFTER`].
pub(crate) fn may_migrate(namespace: &str) -> bool {
    namespace == NAMESPACE || AFTER.iter().any(|(listed, _)| *listed == namespace)
}

/// The highest version this build knows for each namespace: its baseline
/// version, raised by any [`AFTER`] migration. The baseline's own marker,
/// [`NAMESPACE`], isn't among them.
pub(crate) fn known_versions() -> BTreeMap<&'static str, u32> {
    let mut known = versions();
    for (namespace, migrations) in AFTER {
        let top = migrations.iter().map(|migration| migration.version).max();
        let entry = known.entry(namespace).or_insert(0);
        *entry = (*entry).max(top.unwrap_or(0));
    }
    known
}

fn recorded_versions(conn: &Connection) -> rusqlite::Result<BTreeMap<String, u32>> {
    let has_table: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
                       WHERE type = 'table' AND name = 'cortexkit_schema_version')",
        [],
        |row| row.get(0),
    )?;
    if !has_table {
        return Ok(BTreeMap::new());
    }
    conn.prepare("SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
}

/// Classify a store against the baseline without writing to it.
pub fn classify(conn: &Connection) -> rusqlite::Result<State> {
    let recorded = recorded_versions(conn)?;
    if recorded.is_empty() {
        // The storage library creates its own `cortexkit_*` tables when it
        // opens a file, so only other objects mean the store has a schema.
        let objects: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_schema
             WHERE name NOT LIKE 'sqlite\\_%' ESCAPE '\\'
               AND name NOT LIKE 'cortexkit\\_%' ESCAPE '\\'",
            [],
            |row| row.get(0),
        )?;
        if objects == 0 {
            return Ok(State::Fresh);
        }
    }
    if let Some(&marked) = recorded.get(NAMESPACE) {
        let mut ahead = Vec::new();
        if marked > VERSION {
            ahead.push(Mismatch {
                namespace: NAMESPACE.to_owned(),
                recorded: marked,
                baseline: VERSION,
            });
        }
        for (namespace, known) in known_versions() {
            let have = recorded.get(namespace).copied().unwrap_or(0);
            if have > known {
                ahead.push(Mismatch {
                    namespace: namespace.to_owned(),
                    recorded: have,
                    baseline: known,
                });
            }
        }
        return Ok(if ahead.is_empty() {
            State::Marked
        } else {
            State::Ahead(ahead)
        });
    }
    let mut behind = Vec::new();
    let mut ahead = Vec::new();
    for (namespace, version) in versions() {
        let have = recorded.get(namespace).copied().unwrap_or(0);
        let mismatch = Mismatch {
            namespace: namespace.to_owned(),
            recorded: have,
            baseline: version,
        };
        if have < version {
            behind.push(mismatch);
        } else if have > version {
            ahead.push(mismatch);
        }
    }
    Ok(if !behind.is_empty() {
        State::Behind(behind)
    } else if !ahead.is_empty() {
        State::Ahead(ahead)
    } else {
        State::AtBaseline
    })
}

/// The refusal for a store below the baseline. It names the oldest schema
/// this build can open and the history that can bring the store to it.
pub fn behind_message(behind: &[Mismatch]) -> String {
    let first = &behind[0];
    format!(
        "store_behind_baseline: this build opens only stores at schema baseline {VERSION} or later, \
         the schema built by {SOURCE}; {} namespace(s) are older, first {} at version {} where the \
         baseline needs {}. Open the store once with a prefrontal build from before the baseline \
         to finish its migrations, then retry",
        behind.len(),
        first.namespace,
        first.recorded,
        first.baseline
    )
}

/// The refusal for a store past the versions this build knows.
pub fn ahead_message(ahead: &[Mismatch]) -> String {
    let first = &ahead[0];
    format!(
        "store_ahead: namespace {} is at version {} but this binary knows only up to {}; \
         this binary would serve a schema it cannot query (binary rollback); \
         deploy a binary carrying version {} or newer",
        first.namespace, first.recorded, first.baseline, first.recorded
    )
}

/// Bring a store to the baseline before anything else in the open reads or
/// writes it.
pub(crate) fn reconcile(store: &MigratingStore) -> Result<bool, CoreStoreError> {
    let backend = CoreStoreError::opening_domain;
    let state = store.with_conn(classify).map_err(backend)?;
    let fresh = state == State::Fresh;
    match state {
        State::Fresh => {
            store
                .migrate(
                    NAMESPACE,
                    &[Migration {
                        version: VERSION,
                        statements: SQL,
                    }],
                )
                .map_err(backend)?;
        }
        State::Marked => {}
        State::AtBaseline => {
            // Nothing else runs: the store already has the baseline's schema
            // and rows. Only the record that it is at the baseline is added.
            store
                .with_conn(|conn| {
                    conn.execute(
                        "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix)
                         VALUES (?1, ?2, unixepoch())",
                        params![NAMESPACE, VERSION],
                    )
                })
                .map_err(backend)?;
        }
        State::Behind(behind) => return Err(CoreStoreError::new(behind_message(&behind))),
        State::Ahead(ahead) => return Err(CoreStoreError::new(ahead_message(&ahead))),
    }
    Ok(fresh)
}

/// Run the migrations added after the baseline, in [`AFTER`] order.
pub(crate) fn migrate_after(
    store: &MigratingStore,
    fresh: bool,
    program_version: Option<&str>,
) -> Result<(), CoreStoreError> {
    for (namespace, migrations) in AFTER {
        if !fresh && *namespace == "runner_head_session_hold" {
            store
                .with_conn(|conn| {
                    crate::runner_head_session_hold::mark_first_hold_upgrade(conn, program_version)
                })
                .map_err(CoreStoreError::backend)?;
        }
        crate::refuse_store_ahead(namespace, store.migrate(namespace, migrations))?;
    }
    Ok(())
}

/// An in-memory connection with the whole production baseline schema and
/// its seeded rows, for tests that exercise SQL without opening a store.
#[cfg(test)]
pub(crate) fn test_connection() -> Connection {
    let connection = Connection::open_in_memory().unwrap();
    test_install(&connection);
    connection
}

/// Load the baseline into an empty connection, as a new store gets it.
#[cfg(test)]
pub(crate) fn test_install(connection: &Connection) {
    // The migration runner creates this table before it runs the baseline.
    connection
        .execute_batch(
            "CREATE TABLE cortexkit_schema_version (namespace TEXT NOT NULL, \
             version INTEGER NOT NULL, applied_at_unix INTEGER NOT NULL, \
             PRIMARY KEY (namespace, version))",
        )
        .unwrap();
    connection.execute_batch(SQL).unwrap();
}

/// The baseline's `CREATE` statement for one schema object.
#[cfg(test)]
pub(crate) fn object_sql(name: &str) -> String {
    test_connection()
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name = ?1",
            [name],
            |row| row.get(0),
        )
        .unwrap_or_else(|error| panic!("baseline object {name}: {error}"))
}

/// The baseline's `CREATE` statements for the named schema objects, in
/// order, for tests that build a partial schema. Names the baseline does not
/// have are skipped.
#[cfg(test)]
pub(crate) fn objects_sql(names: &[&str]) -> String {
    let connection = test_connection();
    names
        .iter()
        .filter_map(|name| {
            connection
                .query_row(
                    "SELECT sql FROM sqlite_schema WHERE name = ?1",
                    [name],
                    |row| row.get::<_, String>(0),
                )
                .ok()
        })
        .map(|sql| format!("{sql};\n"))
        .collect()
}
