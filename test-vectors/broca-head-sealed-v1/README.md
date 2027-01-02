# `session.head` with `sealed_through` (Model Runner 0.4.309)

From 0.4.309 on Model Runner declares `sealed_first` (runner contract §9.31.6). So the ordinary answer of `session.head` has one new member for every chat that was ever written: `"sealed_through": N`, the newest message that is served from the seal, 0 when nothing is sealed. Nothing else changes: the four files are the same as in 0.4.308 but for this member.

- A chat that was never written answers as before, without the member.
- `session.read` and `session.history` carry it only when the request asks with `sealed_first`.

To check: does your reader of `session.head` take these files as before? Where the types are strict, the contract's crate knows the member since 0.10.131.
