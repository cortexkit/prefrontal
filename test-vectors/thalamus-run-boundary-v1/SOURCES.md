# Synthetic Thalamus run boundary

The control frames use a synthetic epoch, session, run IDs, and delivery ID.
The rich-UI catalog digest is the SHA-256 of the canonical empty fixture
catalog `{"tools":[]}`. The fixture uses per-frame cursors and sequence numbers;
control ordering within a write is represented by `sub_index`.

Write 51 finishes three messages. Write 52 delivers run B with the legacy
`runner_event` spelling, starts B, then reports run A's delayed completion.
Write 53 starts a message. The tests consume this sequence uninterrupted,
after a restart between B's start and A's finish, and with a retried result
read. In each case, finishing A leaves B active.
