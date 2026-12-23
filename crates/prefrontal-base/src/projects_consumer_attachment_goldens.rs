use super::*;
use sha2::{Digest, Sha256};
#[test]
fn attachment_producer_goldens_pin_request_success_and_refusals() {
    let fixtures = [
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-request.json"),
            "d4732f448e78fd9174d7355e6d9d3e4a3234e9d6497737674c43f191887b09ff",
        ),
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-ok.json"),
            "902cf8e9420ad6cf0ef7ae2b53e6f6fac6754e0f9125c663bdc52497c98624f7",
        ),
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-noop.json"),
            "3f86eef4ef49a93fa57f46fa2a1ae72085ca5491d98a9a02d64736c273a29781",
        ),
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-refusals.json"),
            "3dec6e63cc4be244dfb29b872b7f7380ae8e4abea282b4877ab7f0a46df4037d",
        ),
    ];
    for (bytes, digest) in fixtures {
        assert_eq!(format!("{:x}", Sha256::digest(bytes.as_bytes())), digest);
    }
    let mut request: Value = serde_json::from_str(fixtures[0].0).unwrap();
    let binding = ExecutionBinding {
        project_id: "pj-home".into(),
        root: "/fixture/home".into(),
        incarnation: RootIncarnation {
            kind: "token".into(),
            value: request["params"]["incarnation"].as_str().unwrap().into(),
        },
        registration_epoch: "00000000000000000000000000000002".into(),
        common_dir: "/fixture/home/.git".into(),
    };
    assert!(request["params"]["actor"]
        .as_str()
        .is_some_and(prefrontal_core::identity::is_self));
    request["params"]["actor"] = serde_json::json!(prefrontal_core::MODULE_ID);
    assert_eq!(attachment_request(&binding, "/fixture/worktrees"), request);
    for fixture in [fixtures[1].0, fixtures[2].0] {
        let reply: Value = serde_json::from_str(fixture).unwrap();
        assert!(decode_attachment(reply.clone(), &binding, "/fixture/worktrees").is_ok());
        assert!(decode_attachment(reply.clone(), &binding, "/other/container").is_err());
        let mut stale = binding.clone();
        stale.registration_epoch = "rotated".into();
        assert!(decode_attachment(reply.clone(), &stale, "/fixture/worktrees").is_err());
        let mut missing = reply;
        missing["result"].as_object_mut().unwrap().remove("noop");
        assert!(decode_attachment(missing, &binding, "/fixture/worktrees").is_err());
    }
    let refusals: Value = serde_json::from_str(fixtures[3].0).unwrap();
    for (code, body) in refusals.as_object().unwrap() {
        assert_eq!(body["code"].as_str(), Some(code.as_str()));
        assert_eq!(AttachmentError::Refused(code.clone()).code(), code);
    }
}
