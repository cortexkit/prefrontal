# Head reader leases v1

These samples are captured from core's real `head_reader.grant`,
`head_reader.end`, and `head_reader.list` handlers. The runner is an in-process
stand-in that reports the runner's accepted/applied plan generations through
`session.baseline` and acknowledges `session.refresh`; the catalog and
clock are controlled inputs. `operator_route` is test context, not a wire param.
Core derives the app route from the daemon-attested caller, never the request.

`grant`, `renew`, and `end` show one lease opened from the phone, renewed without
resending the unchanged plan, then ended from the desktop. `expired-list` shows a
second lease expired by the scheduler pass, alongside the closed first lease.
Times are Unix milliseconds. List replies contain at most 100 leases, newest
first; omitting `agent_id` lists leases across heads.

The refusal samples cover operator admission, request shape, missing/ambiguous
reader capability, unsupported runners, unknown/retired/moving/non-runner heads,
a concurrent head change, catalog failure, and a runner refusal. Each refusal
carries a stable `code`; the apps choose their own sentence from it, and `message`
is the plain explanation for anyone reading the raw reply.

`refresh` reports the runner's acknowledgement, not just the store write.
`accepted` with `policy: immediately` means the permission plan was accepted;
a renewal that leaves readers unchanged makes no runner call. A refresh error
does not assert that the runner accepted the change. The audit row's
`revoked_on_runner` says whether removal was confirmed before closure. Automatic
closures have no `ended_route`; closed rows are retained and never changed.

When a prompt/provider change is already waiting for a rebuild, a reader change
keeps that deferred policy. The runner applies the new reader admission at once,
without applying the pending model-input change or rebuilding the prompt cache.

Regenerate locally from the repository root. On macOS, if the checkout's target
directory is on an external drive, set `CARGO_TARGET_DIR` to a build cache on the
internal disk (for example `$HOME/.cache/ck-head-reader-vectors`); external-drive
test executables can raise permission prompts. Remove that cache after recording:

```sh
HEAD_READER_RECORD=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(=head_reader::tests::head_reader_vectors_match_real_handlers)'
```

`SHA256SUMS` covers the handler JSON samples. The sample test named in the command
checks bytes and digests without writing unless `HEAD_READER_RECORD` is set.
