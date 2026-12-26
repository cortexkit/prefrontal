use super::*;

const OLD_HASH: [u8; 32] = [0x11; 32];
const NEW_HASH: [u8; 32] = [0x22; 32];

fn title_piece(directory: &str) -> Piece<'_> {
    Piece {
        directory: Path::new(directory),
        skill_id: "review",
        kind: PieceKind::TitleAndSummary,
    }
}

#[test]
fn new_hash_replaces_only_the_matching_model_identity_and_survives_reopen() {
    let scratch = crate::ScratchDir::new("knowhow-vectors-reopen");
    let descriptor = crate::dev_descriptor(
        "knowhow-test",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let piece = title_piece("/project-a/skills");
    {
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .knowhow_save_vector(piece, "lane-a", &OLD_HASH, &[1.0])
            .unwrap();
        store
            .knowhow_save_vector(piece, "lane-b", &OLD_HASH, &[3.0])
            .unwrap();
        store
            .knowhow_save_vector(piece, "lane-a", &NEW_HASH, &[0.5, -2.5])
            .unwrap();
    }
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(
        store
            .knowhow_read_vector(piece, "lane-a", &OLD_HASH)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .knowhow_read_vector(piece, "lane-a", &NEW_HASH)
            .unwrap(),
        Some(vec![0.5, -2.5])
    );
    assert_eq!(
        store
            .knowhow_read_vector(piece, "lane-b", &NEW_HASH)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .knowhow_read_vector(piece, "lane-b", &OLD_HASH)
            .unwrap(),
        Some(vec![3.0])
    );

    let (rows, bytes): (i64, String) = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*), hex(vector) FROM knowhow_vector WHERE model_identity = 'lane-a'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!((rows, bytes.as_str()), (1, "0000003F000020C0"));
}

#[test]
fn deleting_a_piece_removes_all_its_identities_and_preserves_other_pieces() {
    let scratch = crate::ScratchDir::new("knowhow-vectors-delete");
    let descriptor = crate::dev_descriptor(
        "knowhow-test",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let a = title_piece("/project-a/skills");
    let b = title_piece("/project-b/skills");
    let whole_a = Piece {
        kind: PieceKind::WholeSkill,
        ..a
    };
    let other_skill = Piece {
        skill_id: "search",
        ..a
    };
    for (piece, identity, value) in [
        (a, "lane-a", 1.0),
        (a, "lane-b", 2.0),
        (b, "lane-a", 3.0),
        (whole_a, "lane-a", 4.0),
        (other_skill, "lane-a", 5.0),
    ] {
        store
            .knowhow_save_vector(piece, identity, &OLD_HASH, &[value])
            .unwrap();
    }

    let stored = |piece: Piece<'_>| StoredPiece {
        skill_id: piece.skill_id.to_owned(),
        kind: piece.kind,
    };
    assert_eq!(
        store.knowhow_list_pieces(a.directory).unwrap(),
        vec![stored(a), stored(whole_a), stored(other_skill)],
    );
    assert_eq!(store.knowhow_delete_piece(a).unwrap(), 2);
    assert_eq!(store.knowhow_delete_piece(a).unwrap(), 0);
    assert_eq!(
        store.knowhow_read_vector(a, "lane-a", &OLD_HASH).unwrap(),
        None
    );
    assert_eq!(
        store.knowhow_read_vector(a, "lane-b", &OLD_HASH).unwrap(),
        None
    );
    assert_eq!(
        store.knowhow_list_pieces(a.directory).unwrap(),
        vec![stored(whole_a), stored(other_skill)],
    );
    assert_eq!(
        store.knowhow_list_pieces(b.directory).unwrap(),
        vec![stored(b)]
    );
    for (piece, value) in [(b, 3.0), (whole_a, 4.0), (other_skill, 5.0)] {
        assert_eq!(
            store
                .knowhow_read_vector(piece, "lane-a", &OLD_HASH)
                .unwrap(),
            Some(vec![value])
        );
    }
}

#[test]
fn read_refuses_a_partial_float_in_the_stored_payload() {
    let scratch = crate::ScratchDir::new("knowhow-vectors-corrupt");
    let descriptor = crate::dev_descriptor(
        "knowhow-test",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let piece = title_piece("/project-a/skills");
    store
        .knowhow_save_vector(piece, "lane-a", &OLD_HASH, &[1.0])
        .unwrap();

    store
        .with_conn(|conn| {
            // Bypass the constraint to simulate a corrupted row on the read path.
            conn.pragma_update(None, "ignore_check_constraints", true)?;
            let update = conn.execute("UPDATE knowhow_vector SET vector = x'0000803f00'", []);
            conn.pragma_update(None, "ignore_check_constraints", false)?;
            assert_eq!(update?, 1);
            Ok(())
        })
        .unwrap();

    assert!(store
        .knowhow_read_vector(piece, "lane-a", &OLD_HASH)
        .is_err());
}

// Checks that distinct Unix path bytes survive the same lossy UTF-8 spelling.
#[cfg(unix)]
#[test]
fn directory_keys_preserve_non_utf8_bytes() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let scratch = crate::ScratchDir::new("knowhow-vectors-paths");
    let descriptor = crate::dev_descriptor(
        "knowhow-test",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let a = Piece {
        directory: Path::new(OsStr::from_bytes(b"/skills/\xff")),
        ..title_piece("")
    };
    let b = Piece {
        directory: Path::new(OsStr::from_bytes(b"/skills/\xfe")),
        ..a
    };
    assert_eq!(a.directory.to_string_lossy(), b.directory.to_string_lossy());
    store
        .knowhow_save_vector(a, "lane-a", &OLD_HASH, &[1.0])
        .unwrap();
    store
        .knowhow_save_vector(b, "lane-a", &OLD_HASH, &[2.0])
        .unwrap();
    assert_eq!(
        store.knowhow_read_vector(a, "lane-a", &OLD_HASH).unwrap(),
        Some(vec![1.0])
    );
    assert_eq!(
        store.knowhow_read_vector(b, "lane-a", &OLD_HASH).unwrap(),
        Some(vec![2.0])
    );
}

/// The unused-vector sweep: generated keys under the root whose last use is
/// older than the cutoff go; recent ones, never-stamped ones inside their
/// grace from the migration time, and keys outside the root stay.
#[test]
fn sweep_removes_only_unused_rows_under_its_root() {
    let scratch = crate::ScratchDir::new("knowhow-vectors-sweep");
    let descriptor = crate::dev_descriptor(
        "knowhow-sweep-test",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let root = Path::new("knowhow-generated-tool");
    let unused = root.join("unused-text");
    let recent = root.join("recent-text");
    let unstamped = root.join("unstamped-text");
    fn piece(directory: &Path) -> Piece<'_> {
        Piece {
            directory,
            skill_id: "capability-read",
            kind: PieceKind::WholeSkill,
        }
    }
    let file_skill = title_piece("/project-a/skills");
    for directory in [&unused, &recent, &unstamped] {
        store
            .knowhow_save_vector(piece(directory), "lane-a", &NEW_HASH, &[1.0])
            .unwrap();
    }
    store
        .knowhow_save_vector(file_skill, "lane-a", &NEW_HASH, &[1.0])
        .unwrap();
    let now = crate::now_ms();
    let month = 31 * DAY_MS;
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE knowhow_vector SET last_used_at = ?1 WHERE directory IN (?2, ?3)",
                params![
                    now - month,
                    directory_key(&unused),
                    directory_key(Path::new("/project-a/skills"))
                ],
            )?;
            conn.execute(
                "UPDATE knowhow_vector SET last_used_at = NULL WHERE directory = ?1",
                [directory_key(&unstamped)],
            )?;
            Ok(())
        })
        .unwrap();

    let cutoff = now - 30 * DAY_MS;
    assert_eq!(store.knowhow_sweep_unused(root, cutoff, 16).unwrap(), 1);
    assert!(store.knowhow_list_pieces(&unused).unwrap().is_empty());
    assert_eq!(store.knowhow_list_pieces(&recent).unwrap().len(), 1);
    assert_eq!(
        store.knowhow_list_pieces(&unstamped).unwrap().len(),
        1,
        "a never-stamped row counts as used when the column was added"
    );
    assert_eq!(
        store
            .knowhow_list_pieces(Path::new("/project-a/skills"))
            .unwrap()
            .len(),
        1,
        "rows outside the root are left to their directory scans"
    );

    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE knowhow_vector_use_epoch SET migrated_at = ?1",
                [now - month],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.knowhow_sweep_unused(root, cutoff, 16).unwrap(), 1);
    assert!(store.knowhow_list_pieces(&unstamped).unwrap().is_empty());
    assert_eq!(store.knowhow_list_pieces(&recent).unwrap().len(), 1);
}

/// A use is written at most once a day per row, so reading a vector on every
/// search does not write on every search. One call marks several rows.
#[test]
fn a_use_is_recorded_at_most_once_a_day() {
    let scratch = crate::ScratchDir::new("knowhow-vectors-use");
    let descriptor = crate::dev_descriptor(
        "knowhow-use-test",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let directory = Path::new("knowhow-generated-tool").join("text");
    let piece = Piece {
        directory: &directory,
        skill_id: "capability-read",
        kind: PieceKind::WholeSkill,
    };
    let title = Piece {
        kind: PieceKind::TitleAndSummary,
        ..piece
    };
    for piece in [piece, title] {
        store
            .knowhow_save_vector(piece, "lane-a", &NEW_HASH, &[1.0])
            .unwrap();
    }
    let last_used = || -> i64 {
        store
            .with_read(|conn| {
                conn.query_row("SELECT MIN(last_used_at) FROM knowhow_vector", [], |row| {
                    row.get(0)
                })
            })
            .unwrap()
    };
    let both = || {
        let mut uses = VectorUses::default();
        uses.add(piece, "lane-a");
        uses.add(title, "lane-a");
        uses
    };
    let saved_at = last_used();
    store
        .knowhow_mark_used(both(), saved_at + DAY_MS - 1)
        .unwrap();
    assert_eq!(
        last_used(),
        saved_at,
        "the save already recorded today's use"
    );
    // The second row may have been saved a moment later.
    let next_day = saved_at + DAY_MS + 60_000;
    store.knowhow_mark_used(both(), next_day).unwrap();
    assert_eq!(last_used(), next_day);
}
