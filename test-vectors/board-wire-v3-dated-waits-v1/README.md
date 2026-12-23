# Board wire v3: dated waits

Real-handler `board.state` samples recorded by core's tests, copied byte for
byte from `crates/prefrontal-core-module/tests/fixtures/` so apps can pin this
folder alone.

- `board-wire-v3-timer-waits.json`: timer waits carry `eta_source: "wait"` and
  `eta_ms` set to the timer's fire time. One lane folds into Later (every open
  item is a wait-derived date more than 24 hours away), one doesn't, plus a
  done item.
- `board-wire-v3-own-item-chain.json`: a wait on the owner's own item shows the
  blocker at the end of the chain, with an optional `wait.via` naming the item
  the chain runs through.
