# Room hub replay v1

A change that gives other events for this log parts the numbers of a customer's two computers during an update, because one of them already has the new version and the other one doesn't. Introduce a new rule by a new member of the record, and keep the old result for old records. A post that one computer counts and another one refuses is just as bad: only one of them shows the message.

- `log.json`: records of two shared rooms in the hub's order, each with its number on the hub. They cover posts, refused posts, entering, leaving, rejoining under a new session, reactions, a poll with votes, the stage, a removal, deadlines, a deadline that no longer applies, a record that arrives twice, and two posts of one author within two seconds.
- `events.json`: every event the log leaves in an empty store, with its room, number, kind and event id. A record that isn't listed gives no event. A refused post is listed, because it takes a number. `hub_state` stands at every post: `null` when it counts, `inert` when it was refused.

The test `the_recorded_log_gives_the_recorded_events` applies the log and compares. When it fails, don't change `events.json`: change the rule so that old records give the old result. A new rule gets new records at the end of the log.

All names and ids are made up.
