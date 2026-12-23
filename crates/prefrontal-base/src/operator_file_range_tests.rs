use super::fixture;
use crate::{op_error::ManagerOpError, operator_file as base};
use base::{FILE_BYTES, PAGE_BYTES};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

const READ: &str = base::OP_READ;
const STATUS: &str = base::OP_STATUS;
const RANGE: &str = base::OP_READ_RANGE;
const CHANGED_MESSAGE: &str =
    "The file has changed since you started reading it. Start again with operator.file_read.";

fn params(path: &Path, offset: u64, length: u64, sha256: &str) -> Value {
    json!({"path": path, "offset": offset, "length": length, "sha256": sha256})
}

fn range(
    path: &Path,
    home: &Path,
    offset: u64,
    length: u64,
    sha256: &str,
) -> Result<Vec<u8>, base::FileRangeError> {
    base::read_range_at_home(&params(path, offset, length, sha256), home)
}

fn legacy_read(
    path: &Path,
    home: &Path,
    offset: u64,
    max_bytes: u64,
) -> Result<Value, ManagerOpError> {
    base::dispatch_at_home(
        READ,
        json!({"path": path, "offset": offset, "maxBytes": max_bytes}),
        home,
    )
}

fn sha_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[test]
fn operator_file_read_range_pieces_reassemble_whole_file() {
    let (scratch, home, _) = fixture();
    let content: Vec<u8> = (0..1024 * 1024 + 37).map(|i| (i % 251) as u8).collect();
    let file = scratch.path().join("blob.bin");
    fs::write(&file, &content).unwrap();
    let sha = sha_hex(&content);

    // The digest the app gets from operator.file_read is accepted for every piece.
    let first_read = legacy_read(&file, &home, 0, 10).unwrap();
    assert_eq!(first_read["sha256"], sha);

    for piece_len in [1048576, 300_000, 65_537] {
        let mut joined = Vec::new();
        let mut offset = 0u64;
        while offset < content.len() as u64 {
            let piece = range(&file, &home, offset, piece_len, &sha).unwrap();
            assert_eq!(
                piece.as_slice(),
                &content[offset as usize..(offset as usize + piece.len())]
            );
            offset += piece.len() as u64;
            joined.extend_from_slice(&piece);
        }
        assert_eq!(joined, content, "piece length {piece_len}");
    }

    // A range that crosses EOF is cut at EOF, and offset == size answers zero bytes.
    let tail = range(&file, &home, content.len() as u64 - 10, 10_000, &sha).unwrap();
    assert_eq!(tail.as_slice(), &content[content.len() - 10..]);
    let end = range(&file, &home, content.len() as u64, 1_048_576, &sha).unwrap();
    assert!(end.is_empty());

    // The digest is still checked when the requested piece is empty.
    let stale = range(&file, &home, content.len() as u64, 100, &"0".repeat(64)).unwrap_err();
    assert_eq!(stale.code, "file_changed");
}

#[test]
fn operator_file_read_range_refusals_match_operator_file_read() {
    let (scratch, home, small) = fixture();
    let sha = sha_hex(b"abc");
    let ssh_dir = home.join(".ssh");
    fs::create_dir_all(&ssh_dir).unwrap();
    let ssh_key = ssh_dir.join("id_ed25519");
    fs::write(&ssh_key, b"private key bytes").unwrap();
    let pem = scratch.path().join("secret.pem");
    fs::write(&pem, b"pem secret").unwrap();
    let large = scratch.path().join("large.bin");
    fs::File::create(&large)
        .unwrap()
        .set_len(FILE_BYTES + 1)
        .unwrap();

    // Caller refusal matches word for word.
    let not_phone = base::dispatch_read_range(params(&small, 0, 3, &sha), false).unwrap_err();
    let legacy_not_phone = base::dispatch(READ, json!({"path": small}), false).unwrap_err();
    assert_eq!(not_phone.code, legacy_not_phone.code);
    assert_eq!(not_phone.code, "caller_not_phone");
    assert_eq!(not_phone.message, legacy_not_phone.message);

    // Path, missing-file, folder and size refusals carry exactly the codes and
    // messages operator.file_read gives for the same inputs.
    for path in [
        PathBuf::from("relative.txt"),
        ssh_key.clone(),
        pem.clone(),
        scratch.path().join("missing.bin"),
        home.clone(),
        large.clone(),
    ] {
        let expected = legacy_read(&path, &home, 0, PAGE_BYTES).unwrap_err();
        let got = range(&path, &home, 0, 16, &sha).unwrap_err();
        assert_eq!(
            (got.code, got.message.as_str(), got.detail.clone()),
            (expected.code, expected.message.as_str(), None),
            "{}",
            path.display()
        );
    }

    // Non-string or missing path and unknown fields behave like operator.file_read.
    for (legacy_p, range_p) in [
        (
            json!({"path": null}),
            json!({"path": null, "offset": 0, "length": 3, "sha256": sha}),
        ),
        (json!({}), json!({"offset": 0, "length": 3, "sha256": sha})),
        (
            json!({"path": small, "surprise": true}),
            json!({"path": small, "offset": 0, "length": 3, "sha256": sha, "surprise": true}),
        ),
    ] {
        let expected = base::dispatch_at_home(READ, legacy_p, &home).unwrap_err();
        let got = base::read_range_at_home(&range_p, &home).unwrap_err();
        assert_eq!((got.code, got.message), (expected.code, expected.message));
    }

    // Ambient phone keys are ignored exactly as in operator.file_read.
    let mut ambient = params(&small, 0, 3, &sha);
    for key in ["harness", "session", "sessionId", "callerDirectory"] {
        ambient[key] = json!("ambient-value");
    }
    assert_eq!(base::read_range_at_home(&ambient, &home).unwrap(), b"abc");

    // Range limits.
    for length in [base::RANGE_MAX_BYTES + 1, u64::MAX] {
        let err = range(&small, &home, 0, length, &sha).unwrap_err();
        assert_eq!(err.code, "range_too_large");
        assert_eq!(err.detail, Some(json!({"maxLength": 1048576})));
    }
    let mut base_params = params(&small, 0, 3, &sha);
    for (field, value) in [
        ("length", Value::Null),
        ("length", json!(0)),
        ("length", json!(-1)),
        ("length", json!(1.5)),
        ("length", json!("3")),
        ("offset", Value::Null),
        ("offset", json!(-1)),
        ("offset", json!(1.5)),
        ("offset", json!(4)),
    ] {
        let mut p = base_params.clone();
        p[field] = value;
        let err = base::read_range_at_home(&p, &home).unwrap_err();
        assert_eq!(err.code, "range_invalid", "{p}");
        assert_eq!(err.detail, None, "{p}");
    }
    for (field, value) in [
        ("offset", None),
        ("length", None),
        ("sha256", None),
        ("sha256", Some(Value::Null)),
        ("sha256", Some(json!(42))),
    ] {
        let mut p = base_params.clone();
        match value {
            None => {
                p.as_object_mut().unwrap().remove(field);
            }
            Some(v) => p[field] = v,
        }
        let err = base::read_range_at_home(&p, &home).unwrap_err();
        if field == "offset" || field == "length" {
            assert_eq!(err.code, "range_invalid", "missing {field}");
        } else {
            assert_eq!(err.code, "invalid_params", "bad sha256 {p}");
        }
    }
    base_params["sha256"] = json!("0".repeat(64));
    let stale = base::read_range_at_home(&base_params, &home).unwrap_err();
    assert_eq!(stale.code, "file_changed");
    assert_eq!(stale.message, CHANGED_MESSAGE);
    assert_eq!(stale.detail, Some(json!({"size": 3, "sha256": sha})));
}

#[cfg(unix)]
#[test]
fn operator_file_read_range_refuses_symlink_aliases_to_protected_files() {
    let (scratch, home, _) = fixture();
    let ssh = home.join(".ssh");
    fs::create_dir_all(&ssh).unwrap();
    let secret = ssh.join("id_rsa");
    fs::write(&secret, b"secret").unwrap();
    let alias = scratch.path().join("alias.txt");
    std::os::unix::fs::symlink(&secret, &alias).unwrap();
    let expected = legacy_read(&alias, &home, 0, 4).unwrap_err();
    let got = range(&alias, &home, 0, 4, &sha_hex(b"secret")).unwrap_err();
    assert_eq!(got.code, expected.code);
    assert_eq!(got.code, "path_denied");
}

#[test]
fn operator_file_read_range_changed_file_between_two_pieces() {
    let (_scratch, home, file) = fixture();
    let first_bytes = vec![b'a'; 100];
    let second_bytes = vec![b'b'; 140];
    fs::write(&file, &first_bytes).unwrap();
    let first_sha = sha_hex(&first_bytes);

    assert_eq!(
        range(&file, &home, 0, 40, &first_sha).unwrap(),
        vec![b'a'; 40]
    );

    // Grow the file so both size and content differ from the first piece.
    fs::write(&file, &second_bytes).unwrap();
    let err = range(&file, &home, 40, 40, &first_sha).unwrap_err();
    assert_eq!(err.code, "file_changed");
    assert_eq!(err.message, CHANGED_MESSAGE);
    assert_eq!(
        err.detail,
        Some(json!({"size": second_bytes.len(), "sha256": sha_hex(&second_bytes)}))
    );

    // A same-size rewrite with a fresh timestamp also fails the old digest.
    let third_bytes = vec![b'c'; 140];
    fs::write(&file, &third_bytes).unwrap();
    prefrontal_test_support::set_fixture_modified(
        &file,
        UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000),
    )
    .unwrap();
    let second_sha = sha_hex(&second_bytes);
    let err = range(&file, &home, 0, 50, &second_sha).unwrap_err();
    assert_eq!(err.code, "file_changed");
    assert_eq!(
        err.detail,
        Some(json!({"size": third_bytes.len(), "sha256": sha_hex(&third_bytes)}))
    );
}

#[cfg(unix)]
#[test]
fn operator_file_read_range_hashes_once_for_many_pieces() {
    let (scratch, home, file) = fixture();
    let content: Vec<u8> = (0..PAGE_BYTES * 6 + 123).map(|i| (i % 253) as u8).collect();
    fs::write(&file, &content).unwrap();
    let sha = sha_hex(&content);
    let size = content.len() as u64;

    let before = base::HASH_RUNS.with(|runs| runs.get());
    for (offset, length) in [
        (0, 65_536),
        (65_536, 65_536),
        (131_072, 65_536),
        (0, 1_048_576),
        (10, 100_000),
        (size - 10, 1_048_576),
        (size, 1_048_576),
        (7, 33_333),
    ] {
        let piece = range(&file, &home, offset, length, &sha).unwrap();
        let expected_end = offset.saturating_add(length).min(size) as usize;
        assert_eq!(
            piece.as_slice(),
            &content[offset.min(size) as usize..expected_end],
            "offset={offset} length={length}"
        );
        assert_eq!(
            base::HASH_RUNS.with(|runs| runs.get()),
            before + 1,
            "file must be hashed once across all pieces"
        );
    }

    // A digest already computed by operator.file_read serves pieces without rehashing.
    let other = scratch.path().join("other.bin");
    fs::write(&other, &content).unwrap();
    let read_reply = legacy_read(&other, &home, 0, PAGE_BYTES).unwrap();
    assert_eq!(read_reply["sha256"], sha);
    assert_eq!(base::HASH_RUNS.with(|runs| runs.get()), before + 2);
    for offset in (0..size).step_by(4096) {
        assert!(!range(&other, &home, offset, 4096, &sha).unwrap().is_empty());
    }
    assert_eq!(base::HASH_RUNS.with(|runs| runs.get()), before + 2);
}

#[cfg(unix)]
#[test]
fn operator_file_read_range_refuses_file_changed_mid_read_without_half_piece() {
    let (_scratch, home, file) = fixture();
    let content = vec![b'x'; (PAGE_BYTES * 4) as usize];
    fs::write(&file, &content).unwrap();
    let sha = sha_hex(&content);
    let grown_len = content.len() + 11;

    let path_for_hook = file.clone();
    base::MID_READ_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            use std::io::Write;
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&path_for_hook)
                .unwrap();
            f.write_all(b"grown-bytes").unwrap();
            f.sync_all().unwrap();
        }));
    });
    let err = range(&file, &home, PAGE_BYTES, 4096, &sha).unwrap_err();
    assert_eq!(err.code, "file_changed");
    assert_eq!(err.message, CHANGED_MESSAGE);
    let detail = err.detail.unwrap();
    assert_eq!(detail["size"], grown_len);
    assert!(detail.get("sha256").is_none(), "no digest of half a file");

    // operator.file_read keeps its own concurrent-change refusal code.
    fs::write(&file, &content).unwrap();
    let path_for_hook = file.clone();
    base::MID_READ_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            use std::io::Write;
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&path_for_hook)
                .unwrap();
            f.write_all(b"grown-bytes").unwrap();
        }));
    });
    let legacy_err = legacy_read(&file, &home, PAGE_BYTES, 4096).unwrap_err();
    assert_eq!(
        (legacy_err.code, legacy_err.message.as_str()),
        ("path_denied", "file changed while reading; retry")
    );

    // A clean read afterwards still returns exact bytes and the true digest.
    let current = fs::read(&file).unwrap();
    assert_eq!(current.len(), grown_len);
    let current_sha = sha_hex(&current);
    assert_eq!(
        range(&file, &home, 0, 100, &current_sha).unwrap(),
        current[..100].to_vec()
    );
    assert_eq!(
        range(&file, &home, grown_len as u64 - 11, 100, &current_sha).unwrap(),
        current[grown_len - 11..].to_vec()
    );
}
