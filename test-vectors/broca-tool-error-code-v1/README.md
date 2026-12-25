# A failed tool result that keeps the tool's own error code

Model Runner keeps the `errorCode` that a tool gave as `provider_error_code` beside `is_error`,
also when the result is short (before, only a cut result had it). One step makes six calls to a
synthetic tool:

| Call | Result |
| --- | --- |
| `c-coded` | failed with a code |
| `c-plain` | failed without a code: no member |
| `c-longc` | failed with a code over 128 bytes: no member |
| `c-max` | failed with a code of exactly 128 bytes |
| `c-cut` | failed with a code, and the text was cut |
| `c-unkn` | `outcome_unknown`, Model Runner's own error: no member |

`session.read.reply.json` is the stored chat, `session.subscribe.tool_results.jsonl` the live frame of
each result. Prefrontal doesn't read the code. The test holds that it reads everything else unchanged.
