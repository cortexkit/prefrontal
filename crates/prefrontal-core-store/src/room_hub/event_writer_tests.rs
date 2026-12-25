//! `event_writer_box` against ids minted by the functions that mint them.

use super::*;

const ROOM: &str = "rm_writer:5:öffice";
const WRITER: &str = "0123456789abcdef0123456789abcdef";

fn hub(digit: &str) -> String {
    digit.repeat(64)
}

#[test]
fn a_minted_event_id_names_its_writer_only_when_a_live_write_minted_it() {
    let live = hub_room_event_id(ROOM, WRITER, "l", "17");
    let carried = reseed::carried_id(ROOM, &hub("a"), &live);
    let carried_twice = reseed::carried_id(ROOM, &hub("b"), &carried);
    for id in [&live, &carried, &carried_twice] {
        assert_eq!(event_writer_box(ROOM, id), Some(WRITER), "{id}");
        assert_eq!(event_writer_box("rm_other", id), None, "{id}");
    }

    let history = hub_room_event_id(ROOM, WRITER, "h", "17");
    let reseeded = hub_room_event_id(ROOM, WRITER, &format!("h:{}", hub("a")), "17");
    let elsewhere = hub_room_event_id("rm_other", WRITER, "l", "17");
    for id in [
        &history,
        &reseeded,
        &elsewhere,
        &reseed::carried_id(ROOM, &hub("a"), &history),
        &reseed::carried_id(ROOM, &hub("a"), &elsewhere),
        &reseed::carried_id(ROOM, "not-a-hub", &live),
        &pending::local_event_id(ROOM, 17),
        // The further events that one record appends.
        &framed_room_effect_id("ev", &[&live, "1"]),
    ] {
        assert_eq!(event_writer_box(ROOM, id), None, "{id}");
    }
}

#[test]
fn an_id_that_was_not_framed_exactly_names_nobody() {
    let live = hub_room_event_id(ROOM, WRITER, "l", "17");
    for id in [
        live.replace(":32:", ":032:"),
        live.replace(":32:", ":+32:"),
        live.replace(":32:", ":31:"),
        live.replace(":32:", ":99:"),
        format!("{live}:"),
        format!("{live}:1:x"),
        format!("{live}8"),
        live.trim_start_matches("ev").to_owned(),
        // A length that ends inside the two bytes of a letter.
        "ev:1:ö".to_owned(),
        String::new(),
        hub_room_event_id(ROOM, &WRITER.to_uppercase(), "l", "17"),
        hub_room_event_id(ROOM, &WRITER[1..], "l", "17"),
        hub_room_event_id(ROOM, WRITER, "l", "017"),
        hub_room_event_id(ROOM, WRITER, "l", "0"),
        hub_room_event_id(ROOM, WRITER, "l", "-1"),
    ] {
        assert_ne!(id, live);
        assert_eq!(event_writer_box(ROOM, &id), None, "{id}");
    }
}
