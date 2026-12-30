# Mail notice management operations

`lifecycle.json` records a synthetic exchange with Agent Coordination. The
caller is the Automations module (`reserved:basal`) on its own management route,
without the stamp that names an automation or a Fonso. It shows a retry before assignments are known, acceptance
after a refresh, a read, a revision-specific withdrawal, and closing an
accepted or unseen batch. A closed id cannot be accepted by a later submit.

A `result` stands in the reply's body as shown. An `error` stands here for a refusal
frame of the wire (type `Error` with `code`, `message` and optional `detail`), not for a body
with a member `error`.

To regenerate from the repository root:

```sh
MAIL_NOTICE_SAMPLES_DIR="$PWD/test-vectors/mail-notice-v1" \
  cargo nextest run --locked -p prefrontal-core-module --features fault-seams,test-support --bins \
  -E 'test(/mail_notice_management_samples/)'
```
