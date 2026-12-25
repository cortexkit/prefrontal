use super::*;

/// What a tip's own full set of headers answers, the numbered one answers too, for
/// every patch that is put to it: those the seed can't match.
#[test]
fn numbered_tip_headers_answer_like_a_set_of_their_own() {
    let mut state = 7_u64;
    let mut random = |below: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) % below
    };
    let mut headers = |exact: u64, uncertain: u64| Headers {
        exact: (0..exact).map(|_| random(4_000)).collect(),
        uncertain: (0..uncertain)
            .map(|_| Some(random(40)).filter(|path| *path != 0))
            .collect(),
    };
    let seed = headers(300, 4);
    let deltas: Vec<_> = (0..12)
        .map(|index| headers(index * 40, index % 4))
        .collect();
    let patches: Vec<_> = (0..2_000)
        .map(|index| Header {
            signature: random(4_000),
            paths: (0..index % 3).map(|_| random(40)).collect(),
        })
        .collect();

    let mut numbers = HeaderNumbers::default();
    let mut tips: Vec<(TipHeaders, Headers)> = Vec::new();
    tips.resize_with(4, Default::default);
    let mut answers = [0, 0];
    for (index, delta) in deltas.into_iter().enumerate() {
        let (tip, own) = &mut tips[index % 4];
        own.exact.extend(&delta.exact);
        own.uncertain.extend(&delta.uncertain);
        numbers.add(tip, delta, &seed);
        for (tip, own) in &tips {
            for patch in patches.iter().filter(|patch| !seed.may_match(patch)) {
                let expected = own.may_match(patch);
                assert_eq!(numbers.may_match(tip, patch), expected);
                answers[usize::from(expected)] += 1;
            }
        }
    }
    assert!(answers.iter().all(|count| *count > 1_000), "{answers:?}");
}
