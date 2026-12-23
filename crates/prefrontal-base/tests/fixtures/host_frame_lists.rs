use super::steer_frame_claude_code::frame_json;
use serde_json::Value;

pub struct Case {
    pub name: &'static str,
    pub entry: Value,
    pub words: Option<&'static [(u32, &'static str)]>,
}

pub fn host_frame_lists() -> impl Iterator<Item = Case> {
    const BLUE: (u32, &str) = (1, "Try the blue dial. ");
    const BRASS: (u32, &str) = (2, "Leave the brass latch open.");
    macro_rules! sample {
        ($file:literal, $words:expr) => {
            (
                $file,
                include_str!(concat!(
                    "../../../../test-vectors/host-frames-llm-runner-0.9.7/",
                    $file
                )),
                $words,
            )
        };
    }
    let cases: [(_, _, Option<&[(u32, &str)]>); 5] = [
        sample!("two-frames-read.json", Some(&[BLUE, BRASS])),
        sample!("one-frame-read.json", Some(&[(1, BRASS.1)])),
        sample!("bad-tail-read.json", Some(&[BLUE])),
        sample!("bad-tail-candidates.json", Some(&[BLUE])),
        sample!("refused-read.json", None),
    ];
    let mut all_invalid = frame_json(cases[3].1);
    all_invalid["host_frames"][0]["head_bytes"] = 0.into();
    cases
        .into_iter()
        .map(|(name, raw, words)| Case {
            name,
            entry: frame_json(raw),
            words,
        })
        .chain([Case {
            name: "all-invalid-frames",
            entry: all_invalid,
            words: Some(&[]),
        }])
}

pub fn recorded_host_frames() -> impl Iterator<Item = Case> {
    let samples: [(&str, &str, &[(u32, &str)]); 2] = [
        (
            "one-frame-2.1.331",
            include_str!("../../../../test-vectors/host-frames-v1/one-frame-2.1.331/session-read-message.json"),
            &[(0, "please also check the logs")],
        ),
        (
            "two-frames-2.1.332",
            include_str!("../../../../test-vectors/host-frames-v1/two-frames-2.1.332/session-read-message.json"),
            &[(1, "MID_TURN_FIRST"), (2, "MID_TURN_SECOND")],
        ),
    ];
    samples.into_iter().map(|(name, raw, words)| Case {
        name,
        entry: frame_json(raw),
        words: Some(words),
    })
}
