use std::{path::Path, time::Duration};

/// The daemon issues a nonce only to a supervised child. Keep that child's
/// lifetime tied to the fixture while the parent drives its wire-level provider.
#[test]
#[ignore = "helper process launched only by the flow package daemon fixture"]
fn supervised_basal_identity_host() {
    let Ok(path) = std::env::var("FLOW_PACKAGE_NONCE_FILE") else {
        return;
    };
    let nonce = subc_os::launch_nonce()
        .unwrap()
        .expect("supervised basal nonce");
    use std::io::Write;
    let mut file =
        prefrontal_base::private_state::create_new_private_file(Path::new(&path)).unwrap();
    file.write_all(nonce.value().as_bytes()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while Path::new(&path).exists() && std::time::Instant::now() < deadline {
        std::thread::park_timeout(Duration::from_millis(100));
    }
}
