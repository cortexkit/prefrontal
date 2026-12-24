use crate::harness_move::{
    ports::{PartEnd, SealedPart},
    sealed::check_list,
};

/// A part of messages `first` to `last`, each with its own `§N§` number.
pub(super) fn part(store: &str, first: u64, last: u64) -> SealedPart {
    SealedPart {
        store: store.into(),
        locator: format!("{store}-{first}"),
        incarnation: "one".into(),
        position: format!("at-{last}"),
        first,
        tag_before: first - 1,
        through: PartEnd {
            ordinal: last,
            mid: format!("m{last}"),
            tag_checkpoint: last,
        },
    }
}

fn saved() -> Vec<SealedPart> {
    vec![part("thalamus-harness", 1, 5), part("broca", 6, 9)]
}

#[test]
fn a_list_may_stay_grow_its_last_part_and_gain_parts() {
    assert_eq!(check_list(None, &saved()), Ok(()));
    assert_eq!(check_list(Some(&saved()), &saved()), Ok(()));
    let grown = vec![part("thalamus-harness", 1, 5), part("broca", 6, 20)];
    assert_eq!(check_list(Some(&saved()), &grown), Ok(()));
    let mut longer = grown;
    longer.push(part("thalamus-harness", 21, 30));
    assert_eq!(check_list(Some(&saved()), &longer), Ok(()));
}

/// Nothing of a young chat is closed. Its first part comes with a later switch.
#[test]
fn a_list_may_be_empty_until_the_first_part() {
    assert_eq!(check_list(None, &[]), Ok(()));
    assert_eq!(check_list(Some(&[]), &[]), Ok(()));
    assert_eq!(check_list(Some(&[]), &saved()), Ok(()));
}

#[test]
fn a_list_that_lost_changed_or_shrank_a_part_is_refused() {
    type Edit = fn(&mut Vec<SealedPart>);
    let cases: [(&str, Edit); 14] = [
        ("part_lost", |parts| {
            parts.pop();
        }),
        ("part_lost", |parts| parts.clear()),
        ("message_numbers_broken", |parts| {
            parts.remove(0);
        }),
        ("older_part_changed", |parts| {
            parts[0].position = "at-6".into()
        }),
        ("older_part_changed", |parts| {
            parts[0].through.mid = "other".into()
        }),
        ("last_part_replaced", |parts| {
            parts[1].locator = "other".into()
        }),
        ("last_part_replaced", |parts| {
            parts[1].incarnation = "two".into()
        }),
        ("last_part_replaced", |parts| {
            parts[1].store = "thalamus-harness".into()
        }),
        ("last_part_shrank", |parts| parts[1] = part("broca", 6, 8)),
        ("last_part_shrank", |parts| {
            parts[1].through.ordinal = 12;
            parts[1].through.tag_checkpoint = 8;
        }),
        ("last_message_changed", |parts| {
            parts[1].through.mid = "other".into()
        }),
        ("message_numbers_broken", |parts| parts[1].first = 7),
        ("tag_numbers_broken", |parts| parts[1].tag_before = 6),
        ("malformed_part", |parts| parts[1].store = "Broca".into()),
    ];
    for (reason, edit) in cases {
        let mut list = saved();
        edit(&mut list);
        assert_eq!(check_list(Some(&saved()), &list), Err(reason), "{list:?}");
    }
}

#[test]
fn a_list_holds_at_most_256_parts() {
    let parts: Vec<_> = (1..=257).map(|n| part("broca", n, n)).collect();
    assert_eq!(check_list(None, &parts[..256]), Ok(()));
    assert_eq!(check_list(None, &parts), Err("too_many_parts"));
}
