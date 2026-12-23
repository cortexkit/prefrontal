//! The readable name of the flow that sent a digest.
//!
//! Agents and people see this name instead of the flow id: an id such as
//! `acme--flow-board-tidy_0123456789abcdef` says little and repeats in every
//! notice. The id stays in the item's source for code that needs it.

use rusqlite::{Connection, OptionalExtension};

/// Long enough for every real title, short enough for a card's heading.
const MAX_CHARS: usize = 80;

/// The title the flow service sent, else the one in our own copy of the flow's
/// manifest, else a readable part of the id.
pub(crate) fn flow_name(
    conn: &Connection,
    flow_id: &str,
    sent: Option<&str>,
) -> rusqlite::Result<String> {
    if let Some(title) = sent.and_then(clean) {
        return Ok(title);
    }
    let stored: Option<Option<String>> = conn
        .query_row(
            "SELECT json_extract(manifest_json,'$.title') FROM (
                SELECT p.manifest_json,p.version FROM flow_package p JOIN flow_instance i ON i.package=p.package WHERE i.flow_id=?1
                UNION ALL SELECT p.manifest_json,p.version FROM flow_package p JOIN flow_template_instance i ON i.template=p.package AND i.version=p.version WHERE i.flow_id=?1
             ) ORDER BY version DESC LIMIT 1",
            [flow_id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(stored
        .flatten()
        .as_deref()
        .and_then(clean)
        .unwrap_or_else(|| from_id(flow_id).to_owned()))
}

/// The part of a flow id that a reader recognizes, without the publisher in
/// front of it and the random end that tells two copies of one flow apart.
pub fn from_id(flow_id: &str) -> &str {
    let package = flow_id
        .rsplit_once('_')
        .filter(|(name, end)| {
            !name.is_empty() && end.len() == 16 && end.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
        .map_or(flow_id, |(name, _)| name);
    let name = package.rsplit_once("--").map_or(package, |(_, name)| name);
    let name = name.strip_prefix("flow-").unwrap_or(name);
    if name.is_empty() {
        flow_id
    } else {
        name
    }
}

fn clean(title: &str) -> Option<String> {
    let title: String = title
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .filter(|character| !character.is_control())
        .take(MAX_CHARS)
        .collect();
    (!title.is_empty()).then_some(title)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_without_a_title_is_shortened_to_the_part_a_reader_knows() {
        for (id, name) in [
            ("cortexkit--flow-board-tidy_cc1fc29e1b184a4f", "board-tidy"),
            ("board-tidy_c01bc34b9bb1df19", "board-tidy"),
            ("ci-failure-router", "ci-failure-router"),
            ("nightly_build", "nightly_build"),
            ("acme--nightly", "nightly"),
            ("_0123456789abcdef", "_0123456789abcdef"),
            ("acme--flow-", "acme--flow-"),
        ] {
            assert_eq!(from_id(id), name);
        }
    }

    #[test]
    fn a_sent_title_wins_over_the_stored_one_and_the_id_comes_last() {
        let dir = crate::ScratchDir::new("inbox-flow-name");
        let path = dir.join("store.db");
        drop(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "flow-name",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            r#"INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms) VALUES
                 ('nightly',1,printf('%064d',0),'{"title":"Nightly build check"}',1),
                 ('plain',1,printf('%064d',1),'{}',1);
               INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state) VALUES
                 ('nightly_0123456789abcdef','nightly',1,'ag_test',9999999999999,1,'live'),
                 ('plain_0123456789abcdef','plain',1,'ag_test',9999999999999,2,'live');"#,
        )
        .unwrap();
        let name = |id: &str, sent| flow_name(&conn, id, sent).unwrap();
        assert_eq!(name("nightly_0123456789abcdef", Some("Nightly")), "Nightly");
        assert_eq!(
            name("nightly_0123456789abcdef", Some(" ")),
            "Nightly build check"
        );
        assert_eq!(name("plain_0123456789abcdef", None), "plain");
        assert_eq!(name("unknown", None), "unknown");
    }

    #[test]
    fn a_title_is_one_line_of_bounded_length() {
        assert_eq!(
            clean(" Board\n reminders\u{7} ").as_deref(),
            Some("Board reminders")
        );
        assert_eq!(clean(" \n\t"), None);
        assert_eq!(clean(&"é".repeat(200)).unwrap().chars().count(), MAX_CHARS);
    }
}
