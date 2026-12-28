# Sealed pairs v1.5, `session.read` only

Recorded by Third-Party Harnesses (Thalamus). One synthetic chat of each harness, read from the
harness's own store (`session-read.harness.json`) and from the sealed file that a chat leaves behind
when it changes its program (`session-read.sealed.json`). Both sides cover the same messages. In this
version the `role` beside a message agrees on both sides.

The full set also has sealed files, displays and `session.entries`, which nothing here reads.
`SHA256SUMS` pins the files as they were delivered.
