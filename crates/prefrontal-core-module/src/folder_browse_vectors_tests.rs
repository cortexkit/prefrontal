use super::{bind_identity_tests, desktop_operator_vectors::exchange, operator_app_authority};
use prefrontal_base::folder_browse::OP;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{BindIdentity, Principal};

fn bind(channel: u16, harness: &str, principal: Principal) -> super::RouteBindRequest {
    super::RouteBindRequest::new(
        super::RouteHandle::detached(channel, 1),
        super::RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        BindIdentity::new(harness, "example-install"),
    )
    .with_principal(principal)
}

fn callosum() -> Principal {
    Principal::Reserved {
        module_id: "callosum".into(),
    }
}

#[tokio::test]
async fn folder_browse_is_only_for_an_attested_desktop() {
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let local = module
        .bind_route(operator_app_authority::desktop_bind_request(
            1110,
            "ck-desktop",
            "example-install",
        ))
        .await;
    let response = exchange(
        &mut module,
        local,
        &json!({"principal":"direct"}),
        OP,
        json!({"path":"relative"}),
    )
    .await;
    assert_eq!(response["reply"]["code"], "path_not_absolute", "{response}");
    for (channel, harness, principal) in [
        (1111, "fed-phone:example", callosum()),
        (1112, "fed-computer:example", callosum()),
        (1113, "fed-app:", callosum()),
        (1114, "fed-app:example", Principal::Direct),
        (
            1115,
            "fed-app:example",
            Principal::Reserved {
                module_id: "other".into(),
            },
        ),
    ] {
        let route = module.bind_route(bind(channel, harness, principal)).await;
        let reply = exchange(
            &mut module,
            route,
            &json!({"harness":harness}),
            OP,
            json!({}),
        )
        .await;
        assert_eq!(reply["frame"], "error", "{reply}");
        assert_eq!(
            reply["reply"]["code"], "operator_carrier_required",
            "{reply}"
        );
    }
    module.shutdown().await;
}

#[tokio::test]
async fn folder_browse_vectors_match_real_serving_handler() {
    let (handler, scratch) = bind_identity_tests::initialized_handler_at();
    let projects = scratch.join("Projects");
    fs::create_dir_all(projects.join("Alpha")).unwrap();
    fs::create_dir(projects.join("Zulu")).unwrap();
    fs::create_dir(projects.join("Private.key")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("Zulu", projects.join("Link")).unwrap();
    let projects =
        prefrontal_process::strip_windows_verbatim_prefix(&projects.canonicalize().unwrap())
            .into_owned();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(bind(1116, "fed-app:example", callosum()))
        .await;
    let label =
        json!({"principal":"reserved:callosum","surface":"management","harness":"fed-app:example"});

    let mut places = exchange(&mut module, route, &label, OP, json!({})).await;
    assert_eq!(places["frame"], "response", "{places}");
    let mut page = exchange(
        &mut module,
        route,
        &label,
        OP,
        json!({"path":projects,"limit":1}),
    )
    .await;
    assert_eq!(page["frame"], "response", "{page}");
    let first = &page["reply"]["result"];
    assert_eq!(first["folders"][0]["name"], "Alpha");
    let cursor = first["next_cursor"].as_str().unwrap();
    let actual_drive = first["parents"][0]["path"].as_str().unwrap();
    let mut next = exchange(
        &mut module,
        route,
        &label,
        OP,
        json!({"path":projects,"limit":2,"cursor":cursor}),
    )
    .await;
    assert_eq!(next["frame"], "response", "{next}");
    let second = &next["reply"]["result"];
    assert!(second.get("next_cursor").is_none());
    #[cfg(unix)]
    assert_eq!(
        second["folders"][0]["link_target"],
        json!({"name":"Zulu","path":projects.join("Zulu")})
    );
    assert_eq!(
        second["folders"].as_array().unwrap().last().unwrap()["name"],
        "Zulu"
    );

    let mut denied = exchange(
        &mut module,
        route,
        &label,
        OP,
        json!({"path":projects.join("Private.key")}),
    )
    .await;
    assert_eq!(denied["frame"], "error", "{denied}");
    assert_eq!(denied["reply"]["code"], "path_denied", "{denied}");
    module.shutdown().await;

    let (drive, drive_label, home, folder) = if cfg!(windows) {
        (
            r"C:\",
            "Example Local Disk",
            r"C:\Users\example",
            r"C:\Projects",
        )
    } else {
        ("/", "File System", "/home/example", "/Projects")
    };
    let rows = places["reply"]["result"]["places"].as_array().unwrap();
    let mut home_row = rows
        .iter()
        .find(|row| row["kind"] == "home")
        .unwrap()
        .clone();
    home_row["path"] = json!(home);
    let mut drive_row = rows
        .iter()
        .find(|row| row["kind"] == "drive" && row["path"] == actual_drive)
        .or_else(|| rows.iter().find(|row| row["kind"] == "drive"))
        .unwrap()
        .clone();
    assert!(!drive_row["label"].as_str().unwrap().is_empty());
    drive_row["label"] = json!(drive_label);
    drive_row["path"] = json!(drive);
    places["reply"]["result"]["places"] = json!([home_row, drive_row]);

    for sample in [&mut page, &mut next] {
        // Remove the test machine's scratch ancestors, preserving the drive breadcrumb.
        sample["reply"]["result"]["parents"] = json!([{"name":drive_label,"path":drive}]);
        replace_fixture_path(sample, projects.to_str().unwrap(), folder);
    }
    replace_fixture_path(&mut denied, projects.to_str().unwrap(), folder);
    check_samples(BTreeMap::from([
        ("places.json", places),
        ("folder-page.json", page),
        ("folder-page-2.json", next),
        ("protected-path.json", denied),
    ]));
}

fn replace_fixture_path(value: &mut Value, actual: &str, synthetic: &str) {
    match value {
        Value::String(s) if s.starts_with(actual) => s.replace_range(..actual.len(), synthetic),
        Value::Array(values) => values
            .iter_mut()
            .for_each(|v| replace_fixture_path(v, actual, synthetic)),
        Value::Object(object) => object
            .values_mut()
            .for_each(|v| replace_fixture_path(v, actual, synthetic)),
        _ => {}
    }
}

fn check_samples(samples: BTreeMap<&str, Value>) {
    let output = std::env::var_os("FOLDER_BROWSE_VECTOR_OUTPUT").map(PathBuf::from);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/folder-browse-v1");
    let file_name = |name: &str| {
        if cfg!(windows) {
            format!("windows-{name}")
        } else {
            name.to_owned()
        }
    };
    let write_or_check = |name: &str, bytes: &[u8]| {
        if let Some(output) = &output {
            fs::create_dir_all(output).unwrap();
            fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(fs::read(root.join(name)).unwrap(), bytes, "{name}");
        }
    };
    let mut sums = String::new();
    for (name, sample) in samples {
        let name = file_name(name);
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        write_or_check(&name, bytes.as_bytes());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
    }
    let checksums = root.join("SHA256SUMS");
    let belongs_here =
        |line: &&str| line.split_once("  ").unwrap().1.starts_with("windows-") == cfg!(windows);
    if let Some(output) = &output {
        let previous = fs::read_to_string(checksums).unwrap_or_default();
        let other: String = previous
            .lines()
            .filter(|line| !belongs_here(line))
            .flat_map(|line| [line, "\n"])
            .collect();
        let combined = if cfg!(windows) {
            other + &sums
        } else {
            sums + &other
        };
        fs::write(output.join("SHA256SUMS"), combined).unwrap();
    } else {
        let prior = fs::read_to_string(checksums).unwrap();
        assert_eq!(
            prior.lines().filter(belongs_here).collect::<Vec<_>>(),
            sums.lines().collect::<Vec<_>>()
        );
    }
}
