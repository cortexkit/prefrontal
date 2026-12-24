# BROCA reader checks

These are Model Runner (BROCA) samples, copied without changes from the reader folders BROCA shared. `schema-tool-changed-v1` and `schema-tool-changed-tp2-v1` contain raw live and replay subscription frames for `tool_changed`; `queued-turn-receipt-v1` contains raw status and re-send replies; `immediate-turn-receipt-v1` contains raw first-send, status, and exact-retry replies for sends that start their own turn on an idle chat; `turn-end-word-v1` contains raw `session.plan_view` replies and a `session.refresh` refusal, read by `runner_head_broca_turn_end_word_tests.rs` in `prefrontal-base`.

`adopt-open-uploads-v1.1` captures discovery, a session opened before its first message, its upload exchanges across a restart, and the first sends with pictures or a frozen panel persona and tools. Prefrontal replays the captured replies against its runner client in `session_pictures_tests.rs`.

| BROCA folder | SHA-256 of `SHA256SUMS` |
| --- | --- |
| `schema-tool-changed-v1` | `3f3fe5c307aebf451d1fe144109c23c7802fb7d8b4bf5f6c72958572f2f20264` |
| `schema-tool-changed-tp2-v1` | `3b62a31293e4dcc9caa6c0ecb357b796699aeb170eac45baa007480c54081bc5` |
| `queued-turn-receipt-v1` | `a780cb5bd9ff9b7852a2636abf3e8fa46870bdb15950f3a328533bb53112bf89` |
| `immediate-turn-receipt-v1` | `976cce7bc0516fac7573891d5765eacde32541a6707828382e081a9912a1b009` |
| `turn-end-word-v1` | `bf709e03f21ed20e0be2b52353bf79c43d0c0ccda538717ab4e82a40e1d9ee59` |
| `tool-result-cut-v1` | `6e89be33b717b968df324fdf96c5ed91a00a73c28ac8c156be7df93b63db37e9` |
| `adopt-open-uploads-v1.1` | `c3da02ea03cfea5a33b9c44a45977a1565d25b95c1790d93bd5175697b9c2c41` |

Run `shasum -a 256 -c SHA256SUMS` inside each folder to verify its samples.

`tool-result-cut-v1` contains paired Model Runner 0.10.39 / Tool Provider 0.15.38 captures. The synthetic `work` call with cutting enabled retains its text prefix and the final cut notice instead of returning `tool_result_too_large`. Each case includes one display part (`*.display.json`), a full `session.read` reply (`*.entries.json`), and a bare compaction `session.entries` page (`*.session-entries.json`). Neither raw read reply captures a cut of a provider error; the Rust replay adds `provider_error_code` to a copy of the successful cut to check tolerance independently of the actual `is_error` flag. The compaction pages are pinned for comparison; Prefrontal does not consume that route.
| `reply-method-v1` | `ff198bb16445cbe7fd01782b332daed4aa7453a2554ae8aea7d3ccd2600b97d0` |

Run `shasum -a 256 -c SHA256SUMS` inside each folder to verify its samples.

`reply-method-v1` captures a single run across `say`, `text`, and explicit clearing, from live controls to persisted transcript reads. Replay tests are in `crates/prefrontal-runners/src/llm_runner_consumer/broca_reply_method_tests.rs`.
