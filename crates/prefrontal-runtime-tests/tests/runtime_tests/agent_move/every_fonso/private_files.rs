use super::*;
use crate::agent_move::prepare_with_private_files_for_test;
use std::path::{Path, PathBuf};

const PICTURE: &[u8] = b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;";
const SCRIPT: &[u8] = b"#!/bin/sh\nprintf '%s\\n' hello\n";

fn workspace(rig: &Rig) -> PathBuf {
    rig.store
        .module_data_dir()
        .unwrap()
        .unwrap()
        .join("agents")
        .join(AGENT)
        .join("workspace")
}

fn seed(rig: &Rig) -> PathBuf {
    store_placement(rig, true);
    let path = workspace(rig);
    std::fs::create_dir_all(path.join("images")).unwrap();
    std::fs::write(path.join("images/picture.gif"), PICTURE).unwrap();
    std::fs::write(path.join("copy.gif"), PICTURE).unwrap();
    std::fs::write(path.join("empty"), []).unwrap();
    let script_path = path.join("run.sh");
    std::fs::write(&script_path, SCRIPT).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(script_path)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new()
                .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(123_456_789)),
        )
        .unwrap();
    rig.conn()
        .execute(
            "UPDATE runner_head_binding SET project_root=?1 WHERE agent_id='head'",
            [path.to_str().unwrap()],
        )
        .unwrap();
    path
}

fn assert_files(path: &Path) {
    for (name, bytes) in [
        ("images/picture.gif", PICTURE),
        ("copy.gif", PICTURE),
        ("empty", &[]),
        ("run.sh", SCRIPT),
    ] {
        assert_eq!(std::fs::read(path.join(name)).unwrap(), bytes, "{name}");
    }
    let script = std::fs::metadata(path.join("run.sh")).unwrap();
    assert_eq!(
        script.modified().unwrap(),
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(123_456_789)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_ne!(script.permissions().mode() & 0o100, 0);
    }
}

fn receiver(rig: &Rig) -> Receiver {
    store_placement(rig, true);
    let mut receiver = Receiver::new(rig);
    receiver.folders = Some(module_on(rig, Ok(vec![folderless_project(true)])));
    receiver
}

async fn prepare(rig: &Rig, door: &Door, params: &Value) -> Value {
    prepare_with_private_files_for_test(
        rig.store.clone(),
        door,
        &rig.dir.join("files"),
        params,
        30,
        &source_scope::ScopeAck { holds: true },
    )
    .await
    .unwrap()
}

async fn pack(rig: &Rig, cut: &str) -> Door {
    let door = Door::default();
    let mut params = request(cut);
    let described = rig
        .call(&door, "agent_data.describe", &json!({}))
        .await
        .unwrap();
    params["receiver_reads"] = described["formats"]["reads"].clone();
    let prepared = prepare(rig, &door, &params).await;
    assert_eq!(prepared["items"][0]["format"], "prefrontal-agent/5");
    // The receiver's new capabilities don't rewrite the first prepared answer.
    assert_eq!(prepare(rig, &door, &request(cut)).await, prepared);
    rig.call(&door, "agent_data.export", &request(cut))
        .await
        .unwrap();
    door
}

#[tokio::test]
async fn private_files_round_trip_and_a_return_preserves_the_old_workspace() {
    let (a, b) = stores_with("role='head'");
    let original = seed(&a);
    let door = pack(&a, CUT).await;
    let package = super::super::carried_content::stream(&door);
    let mut frames = package.as_slice();
    let next = super::super::carried_content::next_frame;
    let header: Value = serde_json::from_slice(next(&mut frames)).unwrap();
    assert_eq!(header["counts"]["private_files"], 4);
    let rows = header["counts"]
        .as_object()
        .unwrap()
        .values()
        .map(|n| n.as_u64().unwrap())
        .sum::<u64>();
    for _ in 0..rows {
        next(&mut frames);
    }
    // Four paths share three blobs: the two pictures have identical bytes.
    for _ in 0..6 {
        next(&mut frames);
    }
    assert!(frames.is_empty());

    let receiving = receiver(&b);
    receive(&b, &door, &receiving, "agent_data.import", CUT)
        .await
        .unwrap();
    assert!(!workspace(&b).join("run.sh").exists());
    drop(receiving);
    let b = b.restart();
    receive(&b, &door, &receiver(&b), "agent_data.activate", CUT)
        .await
        .unwrap();
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    assert!(text(
        &a,
        "SELECT title FROM user_notice WHERE key LIKE 'left-files:%'"
    )
    .is_none());
    assert_files(&original);
    assert_files(&workspace(&b));

    std::fs::write(workspace(&b).join("work-done"), b"new work").unwrap();
    let door = pack(&b, OTHER_CUT).await;
    let receiving = receiver(&a);
    receive(&a, &door, &receiving, "agent_data.import", OTHER_CUT)
        .await
        .unwrap();
    // A folder already using the date's name must not be overwritten either.
    let backup = original.with_file_name("workspace-1970-01-01");
    std::fs::create_dir(&backup).unwrap();
    std::fs::write(backup.join("mine"), b"existing").unwrap();
    receive(&a, &door, &receiving, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();
    assert_files(&original);
    assert_eq!(
        std::fs::read(original.join("work-done")).unwrap(),
        b"new work"
    );
    let previous = original.with_file_name("workspace-1970-01-01-1");
    assert_files(&previous);
    assert!(!previous.join("work-done").exists());
    assert_eq!(std::fs::read(backup.join("mine")).unwrap(), b"existing");
}

#[tokio::test]
async fn private_files_archive_restore_keeps_an_identical_workspace_and_abort_only_discards_staging(
) {
    let rig = Rig::new();
    let files = seed(&rig);
    let door = pack(&rig, CUT).await;
    super::super::archive::archived(&rig);
    super::super::archive::release(&rig, &door).await;
    assert_files(&files);
    door.restore(OTHER_CUT, Some(CUT));
    let mut params = request(OTHER_CUT);
    params["sourceCutId"] = json!(CUT);
    let receiving = receiver(&rig);
    super::super::incoming::receive_request(&rig, &door, &receiving, "agent_data.import", &params)
        .await
        .unwrap();
    let staged = files.with_file_name(format!(".arriving-{OTHER_CUT}"));
    assert_files(&staged);
    let abort_cut = "33333333333333333333333333333333";
    let mut abort = request(abort_cut);
    abort["sourceCutId"] = json!(CUT);
    // Abort the imported cut, then import again under a fresh cut.
    drop(receiving);
    let rig = rig.restart();
    rig.call(&door, "agent_data.abort", &params).await.unwrap();
    assert!(!staged.exists());
    assert_files(&files);
    door.restore(abort_cut, Some(CUT));
    let receiving = receiver(&rig);
    super::super::incoming::receive_request(&rig, &door, &receiving, "agent_data.import", &abort)
        .await
        .unwrap();
    rig.sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");
    super::super::incoming::receive_request(&rig, &door, &receiving, "agent_data.activate", &abort)
        .await
        .unwrap();
    assert_files(&files);
    assert_eq!(
        std::fs::read_dir(files.parent().unwrap()).unwrap().count(),
        1
    );
}

#[tokio::test]
async fn private_files_need_both_a_writer_and_a_reader_and_fall_back_to_the_notice() {
    for (writer, reads) in [
        (false, Some(vec!["prefrontal-agent/5"])),
        (true, Some(vec!["prefrontal-agent/4"])),
        (true, None),
    ] {
        let rig = Rig::new();
        let files = seed(&rig);
        let door = Door::default();
        let mut params = request(CUT);
        if let Some(reads) = reads {
            params["receiver_reads"] = json!(reads);
        }
        let response = if writer {
            prepare(&rig, &door, &params).await
        } else {
            rig.call(&door, "agent_data.prepare", &params)
                .await
                .unwrap()
        };
        assert_eq!(response["items"][0]["format"], "prefrontal-agent/4");
        rig.call(&door, "agent_data.export", &request(CUT))
            .await
            .unwrap();
        super::super::archive::archived(&rig);
        super::super::archive::release(&rig, &door).await;
        assert_files(&files);
        let notice = text(
            &rig,
            "SELECT body FROM user_notice WHERE key LIKE 'left-files:%'",
        )
        .unwrap();
        assert!(notice.contains(files.to_str().unwrap()));
    }
}
