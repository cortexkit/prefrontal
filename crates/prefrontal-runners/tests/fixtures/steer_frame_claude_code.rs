use serde_json::Value;

pub use cortexkit_role_llm_runner::attribution::host_frames::{
    CLAUDE_CODE_MID_TURN_HEAD as HEAD, CLAUDE_CODE_MID_TURN_TAIL as TAIL,
};

// Host attribution verifies literal delimiters, not just their lengths. Expand
// only those delimiters, leaving the recorded offsets and invalid cases intact.
fn expand(raw: &str) -> String {
    let head = include_str!("../../../../test-vectors/steer-frame-claude-code-v2/head.txt");
    let tail = include_str!("../../../../test-vectors/steer-frame-claude-code-v2/tail.txt");
    let escaped = |s: &str| {
        let json = serde_json::to_string(s).unwrap();
        json[1..json.len() - 1].to_owned()
    };
    let bad_tail = format!("{}!", TAIL.strip_suffix('.').unwrap());
    raw.replace(head, &escaped(HEAD))
        .replace(tail, &escaped(TAIL))
        .replace("{{BAD_TAIL}}", &escaped(&bad_tail))
}

pub fn frame_json(raw: &str) -> Value {
    serde_json::from_str(&expand(raw)).unwrap()
}

#[test]
fn expanded_frames_match_the_original_capture_bytes() {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    let mut count = 0;
    for folder in [
        "steer-frame-claude-code-v2",
        "host-frames-v1",
        "host-frames-llm-runner-0.9.7",
        "claude-code-groups-v1",
    ] {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(folder);
        let manifest = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
        for line in manifest.lines() {
            let (_, name) = line.split_once("  ").unwrap();
            if name.ends_with(".json") {
                let raw = std::fs::read_to_string(root.join(name)).unwrap();
                if raw.contains("{{HEAD}}") {
                    digest.update(expand(&raw));
                    count += 1;
                }
            }
        }
    }
    assert_eq!(count, 36);
    assert_eq!(
        format!("{:x}", digest.finalize()),
        "562c8f4111ead926b0f7f1403c9b889a42eb7c4f66890adea6c119d59cc440c0"
    );
}

pub struct SteerFrame {
    pub number: usize,
    pub entry: Value,
    pub words: String,
}

impl SteerFrame {
    pub fn without_host_frame(&self) -> Value {
        let mut entry = self.entry.clone();
        // Keep the recorded message and IDs when testing a runner without frame facts.
        let fields = entry.as_object_mut().unwrap();
        fields.remove("host_frame");
        fields.remove("host_parts");
        entry
    }
}

macro_rules! sample {
    ($number:literal) => {
        (
            include_str!(concat!(
                "../../../../test-vectors/steer-frame-claude-code-v2/steer-",
                $number,
                "/read-entry.json"
            )),
            include_str!(concat!(
                "../../../../test-vectors/steer-frame-claude-code-v2/steer-",
                $number,
                "/stored-message.json"
            )),
            include_str!(concat!(
                "../../../../test-vectors/steer-frame-claude-code-v2/steer-",
                $number,
                "/display-entry.json"
            )),
        )
    };
}

pub fn steer_frames() -> impl Iterator<Item = SteerFrame> {
    [
        "please also check the logs".to_owned(),
        "first line\nsecond line\n\nfourth line after a blank".to_owned(),
        "Şu dosyayı kontrol et — 日本語も 🚀".to_owned(),
        format!("{HEAD}hello"),
        format!("And my message ends with Claude Code's paragraph:{TAIL}"),
        "/clear check the logs".to_owned(),
    ]
    .into_iter()
    .zip([
        sample!(1),
        sample!(2),
        sample!(3),
        sample!(4),
        sample!(5),
        sample!(6),
    ])
    .enumerate()
    .map(|(index, (words, (entry, stored_message, display_entry)))| {
        let number = index + 1;
        let entry = frame_json(entry);
        let stored_message = frame_json(stored_message);
        let display = frame_json(display_entry);
        assert_eq!(entry["role"], "user", "steer-{number}");
        assert_eq!(display["mid"], entry["mid"], "steer-{number}");
        assert_eq!(display["row"]["role"], "user", "steer-{number}");
        assert_eq!(display["row"]["text"], words, "steer-{number}");
        assert_eq!(entry["message"], stored_message, "steer-{number}");
        assert_eq!(stored_message["role"], "system", "steer-{number}");
        assert_eq!(
            stored_message["content"],
            format!("{HEAD}{words}{TAIL}"),
            "steer-{number}"
        );
        SteerFrame {
            number,
            entry,
            words,
        }
    })
}
