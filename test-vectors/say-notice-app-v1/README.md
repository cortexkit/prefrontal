# Say notice app sample

`say-notice-app.json` captures requests and replies from core's real
`notice.list` and `notice.watch` handlers. The fixture writes say notices through
the store with fixed message locators and delivery decisions. The watch starts
empty, then sees attention routed to the desktop, attention routed to the phone,
an info notice, a keyed update suppressed because the message is already visible
in chat, and that key's `done` resolution. The list reply matches the final watch
page.

`body` and `resolution` are plain: a message's display tags stand there as words, a
link card as "title (host)". When the message was written with tags, `taggedBody`
holds it as it was written (`text`) and the tag language (`dialect`), for an app that
draws them. Without tags it's missing. The info notice shows it.

`message` is present only when the notice's current update came from `say`.
`runner`, `harness`, `sessionId`, and `callKey` locate the message in the chat.
`deliver` is the recorded alert choice: `desktop`, `phone`, or `none`. It does
not confirm that an alert arrived. Resolving a key does not replace the notice's
current update, so the resolved row still links to the last message that updated
it.

The recorder replaces times and the store incarnation (the ID used to detect
cursors from a different store instance) with fixed placeholders. It writes
`seq`, `version`, and `scope` as `null`. Live replies carry the actual values.

Regenerate from the worktree root:

```sh
RECORD_SAY_NOTICE_APP_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/say_notice_app_real_handler_samples$/)'
(cd test-vectors/say-notice-app-v1 && shasum -a 256 say-notice-app.json README.md > SHA256SUMS)
```

Verify with `shasum -a 256 -c SHA256SUMS` from this directory.
