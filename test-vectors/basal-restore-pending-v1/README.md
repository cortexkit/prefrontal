# Automations while a restore waits for the person

`restore-pending-v1.json` holds two requests and the error that Automations
answered to each, recorded by its own tests over a management route. After its
data was brought back from a backup, Automations refuses every operation with
`restore_pending` until the person has looked at what came back.

Prefrontal keeps such a request and sends it again. The test is
`a_restore_that_the_person_has_not_looked_at_refuses_nothing_for_good` in
`crates/prefrontal-ground/src/basal_core_client.rs`.
