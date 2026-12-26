# Finished calls as Voice and Media hands them over

Three `voice.call_deliver` requests, byte for byte as the Voice and Media module (`colliculus`) recorded them from its own handling of an invented call. `recorded_calls_are_accepted_once` sends them to the real operation.

- `with-card.json`: Chat Views stored the call's card before.
- `repeated.json`: the reply to that request was lost, and the module sends the same request again.
- `without-card.json`: the card couldn't be stored, so `notice_record` is missing.
