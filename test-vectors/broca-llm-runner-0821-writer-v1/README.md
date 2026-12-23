# Runner adoption serializer samples

`SHA256SUMS` covers the exact bytes of these files. No live store was opened to record them.
The fresh captures use broca's real serve path and real serializers over a duplex Subconscious connection,
with a file WAL, SQLite projection and scripted model/tool plane.

## Fresh captures

- `tools.before.json` / `tools.after.json`: the baseline accepted continuation and the corrected
  `invalid_params` refusal naming `tools`.
  `tools.fetch-plan-message.before.json` preserves the intermediate refusal that incorrectly
  mentioned a fetch plan; the final body correctly names the session's creating send.
- `owner-{cancel,retract,upload,head}-flow.before.json`: baseline responses captured while the
  flow-stamped first principal was still wrongly admitted as owner. The matching `.after.json`
  bodies show the corrected owner-operation refusal or sender-only head grant. Run-stamped
  `.after.json` samples exercise the same restriction with a run scope. The `.old-message.json`
  files are intermediate corrected-admission captures before the human error wording was fixed;
  the error code and detail did not change with that wording correction.
- `role-describe.before.json` / `role-describe.after.json`: full standard `role.describe` reply
  bodies from the real serve serializer, before and after enabling `message_marks`,
  `media_refs` and the already-served `admission_reports` observations. These are not
  reconstructed wrappers around fixture JSON. The final captures use published runner 0.8.28.
- `marks-send.before.json`: the reader release refusing a marked send. It created no entry, so
  there is no historical marked-read counterpart to invent. `marks-send.after.json` and
  `marks-read.after.json` record an admitted `speaks_for` send and its opted-in read.
  `marks-default-read.after.json` shows omission on the default read;
  `marks-history-{raw,display}.after.json` show the raw-history and display-row facts.
  `notice-{send,read}.after.json` exercise the separate automatic-message mark;
  `marks-conflict.after.json` refuses combining the two marks before writes.
- `photo-media-refs.before.json` / `photo-media-refs.after.json`: a recorded uploaded **synthetic
  test image**, not a photograph. It is the repository's 640×160 PNG text card reading
  `VIOLET 73` (`crates/broca-provider/examples/media-live/fixtures/image.png`). The test uploads,
  commits, sends and reads the actual bytes. No download or personal photograph is used. Before the
  renderer addition the read returned a not-requested text marker; afterward it returns the
  descriptor-shaped `media_ref`, with decoded-byte SHA-256, MIME, byte size and dimensions.
- `runner-0821-tool-result-{inline,media-refs}.jsonl`: final-rule captures of one recorded
  image/PDF tool result. Each file contains the complete reply body on one line. They are
  byte-identical: under `media_refs`, tool results retain today's flattened inline text,
  media markers included, and have **no parts form**. Only media outside tool results becomes
  a `media_ref`.

- `notice-delivered.{before,after}.json`: the real projected `NoticeDelivered` payload
  serializer, not a reconstructed live-event frame. The tool-result branch now includes
  `delivered_as:"tool_result"` because that projection already knows its delivery mode.
- `undeclared-{keep,yield,plan.senders[0].yields}.{before,after}.json`: actual baseline
  accepted replies, then actual field-specific
  `invalid_params` bodies. Supplying these undeclared members, even as false, is no longer
  silently ignored. `undeclared-tag.{before,after}.json` shows the corrected selector
  precedence: `tag`, not `call_key`.
- `marks-{notice,speaks-for}-reuse.json` pin the actual changed-mark retry refusals;
  `unmarked-send.json` captures the unchanged ordinary active reply. Unsuffixed mark/discovery
  JSON files are duplicate fresh captures; their documented `.after.json` aliases contain
  the identical final bodies.

Separate runs naturally have different run identifiers, clocks and history lineage identifiers.
Those incidental values have not been normalized in fresh reply bodies. Error frames contain
error bodies, while successful frames contain their actual `result` envelope.

## Recorded descriptor goldens, not fresh variant frames

`role-describe.{reader,writer,service-tier-writer}.recorded-golden.{before,after}.json` are exact
recorded **descriptor bodies** copied from the pinned serializer goldens. Their `before` versions
come from reader-release commit `cdbe046b326b8338819bf936c77501cda4c37ff5`; their `after` versions
come from the writer fixtures. They are not represented as fresh daemon replies, and no synthetic
`result` envelope was added. Every variant differs only by the same three capability strings.

| Variant | Before bytes | After bytes | After capability count |
| --- | ---: | ---: | ---: |
| Writer | 1876 | 1925 | 53 |
| Reader / optional writers disabled | 1713 | 1762 | 51 |
| Service-tier writer | 2264 | 2313 | 54 |

The fresh standard frame is the primary reader-decoder sample. The recorded variant bodies
show the other boot-switch combinations.
