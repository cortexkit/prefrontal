# Broca head plan-note refreshes

These are the exact `session.refresh` wire bodies that Prefrontal sends for a
fixture Broca head declaring `session_change` and `plan_notes`. The tests run
Prefrontal's normal refresh logic with fixture catalog replies, then record the
body at the runner-port serialization boundary. No bytes are redacted or
reformatted. Each case starts from the same applied generation.

| Body | Fetched change | Expected `system_note` |
| --- | --- | --- |
| `paragraph-change.json` | One paragraph is replaced and another is added. | A paragraph diff, including the old paragraph that no longer applies. |
| `tools-only.json` | The tool provider adds `list`; system text is unchanged. | Omitted. |
| `short-note.json` | 4,096 copies of `é` replace the system text. The UTF-8 text alone is 8,192 bytes, so the full paragraph note would be too large. | The short fallback. |
| `stamp-only.json` | The system-text provider serves a new rich-UI stamp with the same text and plan. | Omitted. |
| `same-joined-text.json` | The second paragraph moves into its own system-text item. The two paragraphs are still in the same order, separated by the same two newlines. | Omitted. |

All five use `notes_until_rebuild`. Under llm-runner 0.9.4 §10.2, this policy
requires a nonempty note of at most 8,192 UTF-8 bytes exactly when the
runner's fetched system text differs from the last applied system text. Broca
and Agent Runner join nonempty item texts in plan order with `\n\n` between
them, without trimming. Empty and absent texts contribute no bytes or
separator. Item identity and rich-UI stamps are not part of that comparison.

`plan_notes_refresh_samples_match_pinned_bytes` recomputes all five bodies and
checks both the exact bytes and `SHA256SUMS`. To regenerate from the repository
root, run:

```sh
CORE_BROCA_PLAN_NOTES_SAMPLE_DIR="$PWD/test-vectors/plan-notes-refresh-v1" \
  cargo nextest run --locked -p prefrontal-base --lib --run-ignored only \
  -E 'test(=runner_head_refresh::tests::plan_notes_samples::write_broca_plan_notes_refresh_sample)'
```
