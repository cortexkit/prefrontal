# Callosum push-target discovery vectors

These discovery replies and refusals pin the wire contract between core's push
sender and the local Callosum service. `cases.json` and `README.md` are copied byte
for byte from Callosum's `test-vectors/push-targets/` directory at commit `122f856`.
The announced tag is
`push-targets-vectors-v1.0` on those same bytes.

SHA-256 of `cases.json`:

```text
c02cd9458b0248283438dc4cd850dcfc337319dcb76f800f710d55cb66e8bebb
```

Core's Callosum decoder and push sender tests consume this corpus directly and
pin its digest. The embedded `push` object is a worker reply: unknown fields must
be ignored, while unavailable targets must not prevent sending to ready targets.

Deploy core's discovery-based sender only after the local Callosum service
provides `callosum.push_targets_read`, because core no longer has a configured
list of destinations. An older or unavailable
Callosum causes a named discovery failure and no notifications; there is no
configured-device fallback.
