# Early run-starting send replies, version 1

These are the **first `session.send` result bodies**, recorded from committed
source while driving real pinned hosts against loopback stand-in model services.
Each file is the exact string returned by `Runner::dispatch`, without
re-serialization, normalization, an added newline, or the wire's `{result: ...}`
envelope. Every recorded send answered `pending` with its committed `run_id` and
no confirmed `delivered` receipt; the same run subsequently completed.

## Files and provenance

| File | Host | Send exercised | Agent Runner commit |
| --- | --- | --- | --- |
| `01-opencode2-send-reply.json` | OpenCode 2.2.3 | First send to a new runner session; `Say hello.`, `send_id: send-early`, fixture loopback model. | `454a202a866ea11fa2d279e6d409b47daa848126` |
| `02-pi-send-reply.json` | Pi 1.5.0, hosted | First runner send after adoption and initial intake; idle legacy `delivery: steer`, `HOSTED_SEND_EARLY`, `send_id: send-early`, model `probe/probe`. | `9a23e95312b6a486c3aa5490cabc6d45c9636fa6` |
| `03-claude-code-send-reply.json` | Claude Code 2.1.318 | First send to a new runner session; `Say hello.`, `send_id: send-early`, fixture loopback model and plan. | `9caa4829d9b440e8c21c9c571cb42113d0e9323e` |

`SHA256SUMS` covers the three JSON bodies and this README, not itself. The fixtures
use synthetic sessions, prompts, plans and credentials in private temporary
stores. No live store, installed login or real model account was used. Pi's
fixture first seeds a native journal with `FIRST_CONTACT`; the file here is its
first **runner** send, after that native turn and initial intake have ended.

## What readers should distinguish

- `pending` plus `run_id` records durable acceptance, not host delivery. A stored
  own run can already be named before the host is asked.
- The send gate remains held through asynchronous hand-over and observation, so
  a later new send still waits for that ordering boundary. A same-id replay reads
  the stored receipt and never hands another prompt over.
- Original-call routing selection remains before the first answer. A stored-only
  replay can report acceptance while that original call is checking routing.
- Joining steers, interrupts and ordered sends retain their existing hand-over
  timing. Pi's default/legacy queue is internally ordered, even while idle, so
  the Pi sample deliberately uses an idle non-ordered steer. An idle default Pi
  send still answers only after the host has been observed.
- New Pi own-run steers use a native prompt, including when reconstructed from
  stored records after restart. Pi steers joining a running turn and ordered
  steers are not reclassified.

## Recording them again

The ignored tests whose names contain `first_send_answers_pending`, in the Agent
Runner's repository, record these files when `THALAMUS_SEND_EARLY_RECORD_DIR`
names an output directory. They need its `test-support` feature and the pinned
hosts.
