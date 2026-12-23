//! Operator content pages across the local agent registry.

use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::artifact::{row_to_artifact, ArtifactRecord, ARTIFACT_COLUMNS};
use crate::reviews::ReviewSummary;
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContentListFilter {
    pub workspace_id: Option<String>,
    pub project_id: Option<String>,
    pub agent_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentListPosition {
    pub created_at: i64,
    pub id: String,
}

pub struct UserArtifactRow {
    /// The newest copy the row stands for.
    pub artifact: ArtifactRecord,
    pub agent_name: String,
    pub project_roots: Vec<String>,
    /// Why the newest copy exists; see [`origin_sql`].
    pub origin: String,
    /// Every listed copy the row stands for, newest first, once per ask the
    /// copy is attached to (once with no ask when it is attached to none).
    pub copies: Vec<ArtifactCopy>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactCopy {
    pub artifact_id: String,
    pub ask_id: Option<String>,
}

/// Why an artifact exists, read from the tables that point at it. The first
/// match wins: a page bundle's manifest (`page_bundle`), a file of a page
/// bundle (`bundle_member`), a review round's snapshot (`review_snapshot`), an
/// ask's attachment (`ask_attachment`), else a file the agent published
/// (`published`). Deriving it keeps every creation path correct without each
/// one having to record it.
fn origin_sql(alias: &str) -> String {
    format!(
        "CASE WHEN EXISTS(SELECT 1 FROM page_bundle b WHERE b.bundle_id={alias}.artifact_id) THEN 'page_bundle'
         WHEN EXISTS(SELECT 1 FROM page_bundle_file f WHERE f.artifact_id={alias}.artifact_id) THEN 'bundle_member'
         WHEN EXISTS(SELECT 1 FROM review_round x WHERE x.snapshot_artifact_id={alias}.artifact_id) THEN 'review_snapshot'
         WHEN EXISTS(SELECT 1 FROM ask_artifact k WHERE k.artifact_id={alias}.artifact_id) THEN 'ask_attachment'
         ELSE 'published' END"
    )
}

/// Whether the artifact under `alias` belongs in the list: always with
/// `include_all`, otherwise only when its origin is not a hidden one.
fn listed_sql(alias: &str, include_all: bool) -> String {
    if include_all {
        return "1".into();
    }
    format!(
        "NOT EXISTS(SELECT 1 FROM page_bundle b WHERE b.bundle_id={alias}.artifact_id)
         AND NOT EXISTS(SELECT 1 FROM page_bundle_file f WHERE f.artifact_id={alias}.artifact_id)
         AND NOT EXISTS(SELECT 1 FROM review_round x WHERE x.snapshot_artifact_id={alias}.artifact_id)"
    )
}

/// The request's project and workspace filters as conditions on the artifact
/// `alias`, whose owner is the agent row `a`. The filters bind as `?{project}`
/// and `?{workspace}`; an unset filter still names its parameter so every
/// statement binds the same parameters.
fn scope_sql(alias: &str, filter: &ContentListFilter, project: u8, workspace: u8) -> String {
    let project = if filter.project_id.is_some() {
        format!("{alias}.project_id=?{project}")
    } else {
        format!("?{project} IS NULL")
    };
    let workspace = if filter.workspace_id.is_some() {
        format!(
            "CASE WHEN {alias}.project_id IS NULL THEN {}
             ELSE (SELECT copy_place.workspace_id FROM agent_placement copy_place
                   WHERE copy_place.project_id={alias}.project_id) END=?{workspace}",
            crate::agent_identity_replica::placement_workspace_sql("a")
        )
    } else {
        format!("?{workspace} IS NULL")
    };
    format!("{project} AND {workspace}")
}

/// Files with the same owner and bytes are one row in the list, placed at
/// their newest listed copy: a row is shown only when no newer copy that the
/// same request would list exists. Links and unsealed files have no digest and
/// never collapse. The newer copy must pass the request's filters too, so a
/// filtered page collapses only the copies it shows and the cursor of one
/// filtered page continues on the same rows.
fn newest_copy_sql(filter: &ContentListFilter, include_all: bool) -> String {
    format!(
        "(r.digest IS NULL OR NOT EXISTS(SELECT 1 FROM artifact s INDEXED BY artifact_digest_idx
            WHERE s.digest=r.digest AND s.owner_agent_id=r.owner_agent_id
            AND (s.created_at,s.artifact_id) > (r.created_at,r.artifact_id)
            AND {} AND {}))",
        listed_sql("s", include_all),
        scope_sql("s", filter, 2, 3)
    )
}

/// The listed copies a row stands for, with the asks each is attached to. A
/// collapsed row binds its digest and owner as `?1` and `?2` and the request's
/// project and workspace filters as `?3` and `?4`; a row without a digest
/// binds only its own id as `?1`.
pub(crate) fn copies_sql(collapsed: bool, filter: &ContentListFilter, include_all: bool) -> String {
    let (from, copies) = if collapsed {
        (
            "artifact s INDEXED BY artifact_digest_idx JOIN agent a ON a.agent_id=s.owner_agent_id",
            format!(
                "s.digest=?1 AND s.owner_agent_id=?2 AND {} AND {}",
                listed_sql("s", include_all),
                scope_sql("s", filter, 3, 4)
            ),
        )
    } else {
        ("artifact s", "s.artifact_id=?1".to_string())
    };
    format!(
        "SELECT s.artifact_id,k.request_id FROM {from}
         LEFT JOIN ask_artifact k ON k.artifact_id=s.artifact_id
         WHERE {copies}
         ORDER BY s.created_at DESC,s.artifact_id DESC,k.request_id"
    )
}

pub struct UserReviewRow {
    pub review: ReviewSummary,
    pub agent_name: String,
    pub project_id: Option<String>,
    pub project_roots: Vec<String>,
    pub artifact_title: Option<String>,
    pub artifact_mime: Option<String>,
    pub artifact_byte_count: Option<i64>,
}

fn roots_from_row(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Vec<String>> {
    let raw: Option<String> = row.get(index)?;
    raw.map(|raw| {
        serde_json::from_str(&raw).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                index,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    })
    .transpose()
    .map(Option::unwrap_or_default)
}

/// One page of either list. `include_all` lists every artifact origin; it has
/// no effect on the review list.
pub(crate) fn page_sql(
    artifact: bool,
    filter: &ContentListFilter,
    cursor: bool,
    include_all: bool,
) -> String {
    let (table, owner, project, time, id, index) = if artifact {
        (
            "artifact",
            "r.owner_agent_id",
            "r.project_id",
            "r.created_at",
            "r.artifact_id",
            if filter.agent_id.is_some() {
                "artifact_owner_created_idx"
            } else if filter.project_id.is_some() {
                "artifact_project_created_idx"
            } else {
                "artifact_list_newest"
            },
        )
    } else {
        (
            "review",
            "r.agent_id",
            "a.project_id",
            "r.created_at_ms",
            "r.review_id",
            if filter.agent_id.is_some() {
                "review_list_by_agent"
            } else {
                "review_list_newest"
            },
        )
    };
    let mut conditions = vec![format!("a.agent_id={owner}")];
    if filter.agent_id.is_some() {
        conditions.push(format!("{owner}=?1"));
    } else {
        conditions.push("?1 IS NULL".into());
    }
    if filter.project_id.is_some() {
        conditions.push(format!("{project}=?2"));
    } else {
        conditions.push("?2 IS NULL".into());
    }
    if filter.workspace_id.is_some() {
        let owner_workspace = crate::agent_identity_replica::placement_workspace_sql("a");
        conditions.push(format!(
            "CASE WHEN {project} IS NULL THEN {owner_workspace} ELSE p.workspace_id END=?3"
        ));
    } else {
        conditions.push("?3 IS NULL".into());
    }
    if cursor {
        conditions.push(format!("({time},{id}) < (?4,?5)"));
    } else {
        conditions.push("?4 IS NULL AND ?5 IS NULL".into());
    }
    if artifact {
        conditions.push(listed_sql("r", include_all));
        conditions.push(newest_copy_sql(filter, include_all));
    }
    let columns = if artifact {
        format!(
            "{}, a.name, p.roots_json, {}",
            ARTIFACT_COLUMNS
                .split(',')
                .map(|c| format!("r.{c}"))
                .collect::<Vec<_>>()
                .join(","),
            origin_sql("r")
        )
    } else {
        "r.review_id,r.agent_id,r.subject_kind,r.subject_json,r.ask_request_id,
         r.created_at_ms,r.updated_at_ms,
         (SELECT COUNT(*) FROM review_round x WHERE x.review_id=r.review_id),
         (SELECT COUNT(*) FROM review_note n WHERE n.review_id=r.review_id),
         (SELECT COUNT(*) FROM review_note n WHERE n.review_id=r.review_id AND n.state='open'),
         (SELECT COUNT(*) FROM review_reply q WHERE q.review_id=r.review_id AND q.author_kind='agent'),
         (SELECT MAX(q.created_at_ms) FROM review_reply q WHERE q.review_id=r.review_id AND q.author_kind='agent'),
         a.name,a.project_id,p.roots_json,subject_artifact.title,subject_artifact.mime,
         subject_artifact.byte_count".to_string()
    };
    let subject_join = if artifact {
        ""
    } else {
        "LEFT JOIN artifact subject_artifact ON r.subject_kind='artifact' AND subject_artifact.artifact_id=json_extract(r.subject_json,'$.artifact')"
    };
    // Keep the content chronology as the outer scan. Starting at the agent
    // registry would sort and merge separate agent inventories on every page.
    format!(
        "SELECT {columns} FROM {table} r INDEXED BY {index}
        CROSS JOIN agent a LEFT JOIN agent_placement p ON p.project_id={project}
        {subject_join} WHERE {} ORDER BY {time} DESC,{id} DESC LIMIT ?6",
        conditions.join(" AND ")
    )
}

impl AlfonsoCoreStore {
    /// One page of the person's artifact list, newest first. Each row is one
    /// file however many copies of it exist; `include_all` also lists the
    /// copies core made for page bundles and review rounds.
    pub fn artifacts_for_user_page(
        &self,
        filter: &ContentListFilter,
        before: Option<&ContentListPosition>,
        limit: usize,
        include_all: bool,
    ) -> Result<Vec<UserArtifactRow>, CoreStoreError> {
        // `with_read` reads one committed snapshot, so the copies read below
        // belong to the same state as the page that names them.
        self.with_read(|c| {
            let mut rows = c
                .prepare(&page_sql(true, filter, before.is_some(), include_all))?
                .query_map(
                    params![
                        filter.agent_id,
                        filter.project_id,
                        filter.workspace_id,
                        before.map(|p| p.created_at),
                        before.map(|p| p.id.as_str()),
                        limit as i64
                    ],
                    |r| {
                        // The joined columns follow the artifact columns, so their
                        // positions move whenever the artifact gains a column.
                        let joined = ARTIFACT_COLUMNS.split(',').count();
                        Ok(UserArtifactRow {
                            artifact: row_to_artifact(r)?,
                            agent_name: r.get(joined)?,
                            project_roots: roots_from_row(r, joined + 1)?,
                            origin: r.get(joined + 2)?,
                            copies: Vec::new(),
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut collapsed = c.prepare(&copies_sql(true, filter, include_all))?;
            let mut single = c.prepare(&copies_sql(false, filter, include_all))?;
            let copy = |r: &rusqlite::Row<'_>| {
                Ok(ArtifactCopy {
                    artifact_id: r.get(0)?,
                    ask_id: r.get(1)?,
                })
            };
            for row in &mut rows {
                let a = &row.artifact;
                row.copies = match &a.digest {
                    Some(digest) => collapsed
                        .query_map(
                            params![
                                digest,
                                a.owner_agent_id,
                                filter.project_id,
                                filter.workspace_id
                            ],
                            copy,
                        )?
                        .collect::<rusqlite::Result<_>>()?,
                    None => single
                        .query_map(params![a.artifact_id], copy)?
                        .collect::<rusqlite::Result<_>>()?,
                };
            }
            Ok(rows)
        })
    }

    pub fn reviews_for_user_page(
        &self,
        filter: &ContentListFilter,
        before: Option<&ContentListPosition>,
        limit: usize,
    ) -> Result<Vec<UserReviewRow>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(&page_sql(false, filter, before.is_some(), false))?
                .query_map(
                    params![
                        filter.agent_id,
                        filter.project_id,
                        filter.workspace_id,
                        before.map(|p| p.created_at),
                        before.map(|p| p.id.as_str()),
                        limit as i64
                    ],
                    |r| {
                        let raw: String = r.get(3)?;
                        let subject = serde_json::from_str(&raw).map_err(|e| {
                            rusqlite::Error::FromSqlConversionFailure(
                                3,
                                rusqlite::types::Type::Text,
                                Box::new(e),
                            )
                        })?;
                        Ok(UserReviewRow {
                            review: ReviewSummary {
                                review_id: r.get(0)?,
                                agent_id: r.get(1)?,
                                subject_kind: r.get(2)?,
                                subject,
                                ask_request_id: r.get(4)?,
                                created_at_ms: r.get(5)?,
                                updated_at_ms: r.get(6)?,
                                rounds: r.get(7)?,
                                notes: r.get(8)?,
                                open_notes: r.get(9)?,
                                agent_replies: r.get(10)?,
                                last_agent_reply_at_ms: r.get(11)?,
                            },
                            agent_name: r.get(12)?,
                            project_id: r.get(13)?,
                            project_roots: roots_from_row(r, 14)?,
                            artifact_title: r.get(15)?,
                            artifact_mime: r.get(16)?,
                            artifact_byte_count: r.get(17)?,
                        })
                    },
                )?
                .collect()
        })
    }
}

#[cfg(test)]
#[path = "content_lists_tests.rs"]
mod tests;
