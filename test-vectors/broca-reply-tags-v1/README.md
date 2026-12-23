# Broca reply-tag read compatibility

`base/` is Broca 0.4.18; `fix/` is the proposed
Broca 0.4.19. Both subfolders, including their original manifests, are unchanged.
The root `SHA256SUMS` covers all twenty copied files.

Each side contains nine JSON bodies from the real handlers for one synthetic
session using Broca's current compaction contract: four `session.read` media modes, raw and display
`session.history`, `session.head`, three `run.result` replies in an array, and
`session.entries`. The history contains a simple leading tag, two leading tags,
untagged assistant text alongside a tool call, and embedded tag references.
The 0.4.19 bodies expose cleaned text (including removal of embedded tag
references), updated descriptor digests and history version 1 rather than 0.
Output-reference set ids retain their stored version 0. Incarnations, message
ids and wall-clock times differ because the captures are separate sessions.
`session.entries` has unchanged entry/part digests and text. Streamed
`assistant_message` control units are not captured.

Tests in `crates/prefrontal-core-module/src/llm_runner_consumer/` replay these
bodies through the production decoders and transcript runtime, substituting only
the provider transport. The version-upgrade test holds message identities and
incarnation constant to isolate the 0-to-1 history-version bump.

Verify bytes from the repository root:

```sh
python3 - <<'PY'
from pathlib import Path
import hashlib
root = Path('test-vectors/broca-reply-tags-v1')
for line in (root / 'SHA256SUMS').read_text().splitlines():
    expected, name = line.split('  ', 1)
    assert hashlib.sha256((root / name).read_bytes()).hexdigest() == expected, name
print('20 captured files verified')
PY
```
