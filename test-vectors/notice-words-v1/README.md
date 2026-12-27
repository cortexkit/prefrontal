# Agent Coordination notice words

`app.json` records rows from `notice.list`. The `case` names a representative typed notice; `old-row` has no `words` member. Notice state and routing fields are the same as for an English-only notice.

`push.json` records two real seal submissions and their decrypted contents. The first fits with `words`. The second has a list of long names and drops `words` so the English title and body still fit in full. The recipient and its key are test fixtures.

The app and push tests in `prefrontal-base/src/notice_app/tests.rs` and `prefrontal-core-module/src/user_notice_push_tests.rs` write these files when `PREFRONTAL_NOTICE_APP_SAMPLE` and `PREFRONTAL_NOTICE_PUSH_SAMPLE` respectively name output paths. Record with `TZ=UTC`, and update `SHA256SUMS` after recording.
