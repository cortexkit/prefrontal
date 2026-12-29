//! Explicit file replacement history, shared by list, watch and single-ask reads.

use std::collections::HashMap;

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use super::{
    ask_artifacts_conn, ask_extras_for_mutation_conn, forms, get_ask_conn,
    insert_ask_artifacts_conn, json_err, AskRequest, AskRevision,
};

pub(super) fn replace_current_in(
    conn: &Connection,
    ask: AskRequest,
    current: Vec<crate::ArtifactRecord>,
    index: usize,
    artifact_id: &str,
    at: i64,
) -> rusqlite::Result<()> {
    let request_id = &ask.request_id;
    let extras = ask_extras_for_mutation_conn(conn, request_id)?.unwrap_or_default();
    let mut form = forms::get_form_conn(conn, request_id)?;
    let mut revisions = extras.revisions;
    revisions.push(AskRevision {
        revision: extras.revision,
        question: ask.question,
        options: ask.options,
        default_decision: ask.default_decision,
        superseded_at_ms: at,
        title: form.as_ref().map(|form| form.title.clone()),
        questions: form
            .as_ref()
            .and_then(|form| form.rounds.last().map(|round| round.questions.clone())),
        previous: None,
    });
    conn.execute("UPDATE ask_requests SET revision=revision+1, updated_at=?2, revisions_json=?3 WHERE request_id=?1",
        params![request_id, at, serde_json::to_string(&revisions).map_err(json_err)?])?;
    let mut ids = current
        .into_iter()
        .map(|record| record.artifact_id)
        .collect::<Vec<_>>();
    let previous = std::mem::replace(&mut ids[index], artifact_id.to_string());
    record_in(
        conn,
        request_id,
        &previous,
        artifact_id,
        extras.revision + 1,
    )?;
    conn.execute(
        "UPDATE ask_artifact SET is_current=0 WHERE request_id=?1",
        [request_id],
    )?;
    insert_ask_artifacts_conn(conn, request_id, &ids)?;
    super::review_news::attachment_changed_in(conn, request_id, at)?;
    if let Some(form) = form.as_mut() {
        form.revision += 1;
        forms::write_form_conn(conn, request_id, form)?;
    }
    Ok(())
}

/// Replace just the current attachment compared by the review round's caller.
pub(crate) fn replace_review_attachment_in(
    conn: &Connection,
    request_id: &str,
    previous: &str,
    artifact_id: &str,
    at: i64,
) -> rusqlite::Result<bool> {
    let Some(ask) = get_ask_conn(conn, request_id)? else {
        return Ok(false);
    };
    if ask.answered_at.is_some()
        || ask.canceled_at.is_some()
        || ask.auto_proceeded_at.is_some()
        || ask.consumed_at.is_some()
    {
        return Ok(false);
    }
    let current = ask_artifacts_conn(conn, request_id)?;
    let Some(index) = current
        .iter()
        .position(|record| record.artifact_id == previous)
    else {
        return Ok(false);
    };
    crate::artifact::artifact_in_connection(conn, artifact_id)?
        .filter(|record| record.sealed && record.kind == crate::ArtifactKind::File)
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    replace_current_in(conn, ask, current, index, artifact_id, at)?;
    Ok(true)
}

/// The request-id prefix of the primary key bounds this read to the whole reply.
pub(super) const LINEAGE_SQL: &str =
    "SELECT e.request_id, e.replacing_artifact_id, e.replaced_artifact_id,
    e.revision, b.sha256, a.byte_count, e.attached_at_ms
    FROM ask_artifact_replacement e JOIN artifact a ON a.artifact_id=e.replaced_artifact_id
    JOIN artifact_blob b ON b.digest=a.digest
    WHERE e.request_id IN (SELECT value FROM json_each(?1))
    UNION ALL
    SELECT a.request_id, a.artifact_id, a.artifact_id, NULL, b.sha256,
      file.byte_count, COALESCE(
        (SELECT MIN(rr.created_at_ms) FROM review r JOIN review_round rr USING(review_id)
         WHERE r.ask_request_id=a.request_id AND rr.snapshot_artifact_id=a.artifact_id),
        CASE a.added_revision WHEN 1 THEN ask.asked_at ELSE
          (SELECT json_extract(value,'$.supersededAtMs') FROM json_each(ask.revisions_json)
           WHERE json_extract(value,'$.revision')=a.added_revision-1) END)
    FROM ask_artifact a JOIN ask_requests ask USING(request_id)
    JOIN artifact file ON file.artifact_id=a.artifact_id AND file.kind='file' AND file.sealed=1
    JOIN artifact_blob b ON b.digest=file.digest
    WHERE a.request_id IN (SELECT value FROM json_each(?1)) AND a.is_current=1";

#[cfg(test)]
thread_local! {
    static LINEAGE_QUERIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn add_to_projections_in(
    conn: &Connection,
    ids: &str,
    projections: &mut [Value],
) -> rusqlite::Result<()> {
    #[cfg(test)]
    LINEAGE_QUERIES.with(|count| count.set(count.get() + 1));
    let mut statement = conn.prepare(LINEAGE_SQL)?;
    let rows = statement.query_map([ids], |row| {
        let id: String = row.get(2)?;
        let mut earlier = json!({"artifactId": id, "byteCount": row.get::<_, i64>(5)?});
        if let Some(sha256) = row.get::<_, Option<String>>(4)? {
            earlier["sha256"] = json!(sha256);
        }
        if let Some(at) = row.get::<_, Option<i64>>(6)? {
            earlier["attachedAtMs"] = json!(at);
        }
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            id,
            row.get::<_, Option<i64>>(3)?,
            earlier,
        ))
    })?;
    let mut edges: HashMap<(String, String), Vec<(i64, String, Value)>> = HashMap::new();
    let mut metadata = HashMap::new();
    for row in rows {
        let (ask, replacing, replaced, revision, earlier) = row?;
        if let Some(revision) = revision {
            edges
                .entry((ask, replacing))
                .or_default()
                .push((revision, replaced, earlier));
        } else {
            metadata.insert((ask, replacing), earlier);
        }
    }
    for projection in projections {
        let ask = projection["requestID"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let Some(attachments) = projection
            .get_mut("attachments")
            .and_then(Value::as_array_mut)
        else {
            continue;
        };
        for attachment in attachments {
            if attachment["kind"] != "file" {
                continue;
            }
            let Some(id) = attachment["artifactId"].as_str() else {
                continue;
            };
            let mut current = id.to_owned();
            if let Some(fields) = metadata.get(&(ask.clone(), current.clone())) {
                for key in ["sha256", "attachedAtMs"] {
                    if let Some(value) = fields.get(key) {
                        attachment[key] = value.clone();
                    }
                }
            }
            let mut before = i64::MAX;
            let mut earlier: Vec<Value> = Vec::new();
            // Revision decreases even when a review returns to a former artifact.
            while let Some((revision, replaced, entry)) = edges
                .get(&(ask.clone(), current.clone()))
                .and_then(|entries| {
                    entries
                        .iter()
                        .filter(|(revision, _, _)| *revision < before)
                        .max_by_key(|(revision, _, _)| revision)
                })
            {
                let newer = earlier.last_mut().unwrap_or(&mut *attachment);
                // Artifact ids also change on a retitle. Keep the newer pointer
                // and title, but date identical bytes from their first attachment.
                if entry["sha256"].as_str().is_some() && entry["sha256"] == newer["sha256"] {
                    if let Some(at) = entry.get("attachedAtMs") {
                        newer["attachedAtMs"] = at.clone();
                    } else {
                        newer.as_object_mut().unwrap().remove("attachedAtMs");
                    }
                } else {
                    earlier.push(entry.clone());
                }
                before = *revision;
                current = replaced.clone();
            }
            if !earlier.is_empty() {
                earlier.reverse();
                attachment["earlier"] = json!(earlier);
            }
        }
    }
    Ok(())
}

pub(super) fn record_in(
    conn: &Connection,
    ask: &str,
    replaced: &str,
    replacing: &str,
    revision: i64,
) -> rusqlite::Result<()> {
    if replaced == replacing {
        return Ok(());
    }
    conn.execute(
        "INSERT INTO ask_artifact_replacement
         (request_id,replaced_artifact_id,replacing_artifact_id,revision,attached_at_ms)
         SELECT ?1,?2,?3,?4,COALESCE(
           (SELECT MIN(rr.created_at_ms) FROM review r JOIN review_round rr USING(review_id)
            WHERE r.ask_request_id=?1 AND rr.snapshot_artifact_id=?2),
           CASE a.added_revision WHEN 1 THEN ask.asked_at ELSE
             (SELECT json_extract(value,'$.supersededAtMs') FROM json_each(ask.revisions_json)
              WHERE json_extract(value,'$.revision')=a.added_revision-1) END)
         FROM ask_artifact a JOIN ask_requests ask USING(request_id)
         JOIN artifact file ON file.artifact_id=a.artifact_id AND file.kind='file' AND file.sealed=1
         JOIN artifact next ON next.artifact_id=?3 AND next.kind='file' AND next.sealed=1
         WHERE a.request_id=?1 AND a.artifact_id=?2",
        params![ask, replaced, replacing, revision],
    )?;
    Ok(())
}

pub(super) fn record_update_in(
    conn: &Connection,
    ask: &str,
    old: &[String],
    new: &[String],
    revision: i64,
) -> rusqlite::Result<()> {
    let files = |ids: &[String]| -> rusqlite::Result<HashMap<String, Vec<String>>> {
        let mut paths: HashMap<String, Vec<String>> = HashMap::new();
        for id in ids {
            let path: Option<String> = conn.query_row(
                "SELECT source_path FROM artifact WHERE artifact_id=?1 AND kind='file' AND sealed=1",
                [id], |row| row.get(0),
            ).optional()?.flatten();
            if let Some(path) = path {
                paths.entry(path).or_default().push(id.clone());
            }
        }
        Ok(paths)
    };
    let old_paths = files(old)?;
    for (path, replacing) in files(new)? {
        let Some(replaced) = old_paths.get(&path) else {
            continue;
        };
        // A shared path proves a swap only if exactly one file leaves and joins.
        // Co-attached files and reactivated associations do not establish lineage.
        if replaced.len() != 1 || replacing.len() != 1 || replaced == &replacing {
            continue;
        }
        let known: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM ask_artifact WHERE request_id=?1 AND artifact_id=?2)",
            params![ask, replacing[0]],
            |row| row.get(0),
        )?;
        if !known {
            record_in(conn, ask, &replaced[0], &replacing[0], revision)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
