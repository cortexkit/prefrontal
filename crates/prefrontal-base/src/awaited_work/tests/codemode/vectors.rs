use std::{env, fs, path::Path};

use sha2::{Digest, Sha256};

use super::*;

async fn capture(rig: &Rig, scope: Option<&ScopeStamp>, request: Value) -> Value {
    let reply: Value = response(rig.call(scope, request.clone()).await);
    json!({
        "scope_kind": scope.map(|scope| scope.kind),
        "request": request,
        "reply": reply,
    })
}

#[tokio::test]
async fn awaited_work_vectors_match_real_handler() {
    let rig = Rig::new();
    let head = head(A);
    let run = start_head_program(&rig);
    let mut samples = Vec::new();
    let mut direct = open("direct-job", "Direct job");
    direct["params"]["card_id"] = json!("direct-approval");
    let mut update = progress("one", "program-job");
    update["params"]["card_id"] = json!("program-approval");
    for (scope, request) in [
        (
            None,
            request(ops::AWAITED_WORK_SYNC, json!({"instance":"one", "open":[]})),
        ),
        (Some(&head), direct),
        (Some(&run), open("program-job", "Program job")),
        (Some(&run), update),
    ] {
        samples.push(capture(&rig, scope, request).await);
    }
    assert!(rig.store.end_run_scope(RUN).unwrap());
    assert!(rig.store.settle_run_scope_end(RUN).unwrap());
    for request in [
        list(),
        progress("one", "direct-job"),
        list(),
        request(
            ops::AWAITED_WORK_SYNC,
            json!({"instance":"two", "open":["direct-job", "program-job", "unknown-job"]}),
        ),
        finish("two", "program-job", "done"),
        cancel("two", "direct-job"),
    ] {
        samples.push(capture(&rig, None, request).await);
    }

    let output = env::var_os("UPDATE_AWAITED_WORK_VECTORS").map(PathBuf::from);
    let root = output.clone().unwrap_or_else(|| {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/awaited-work-v1")
    });
    let bytes = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    let sums = format!(
        "{:x}  requests-and-replies.json\n",
        Sha256::digest(bytes.as_bytes())
    );
    if output.is_some() {
        fs::create_dir_all(&root).unwrap();
    }
    for (name, content) in [("requests-and-replies.json", bytes), ("SHA256SUMS", sums)] {
        let path = root.join(name);
        if output.is_some() {
            fs::write(&path, &content).unwrap();
        }
        assert_eq!(fs::read_to_string(path).unwrap(), content, "{name}");
    }
}
