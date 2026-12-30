# `tool.catalog` replies with Gmail's mail tool

Recorded once on 30 December 2026 from Service Connections' real handler, branch `mail-1230` (`2626f7cae`),
tool contract 0.15.49, with an invented Fonso that has one active assignment. The mail tool is enabled in this
recording; in every public version it's off and no reply names the tool. Not pinned in our repository,
because the other tools' texts change more often.

- `head-empty-params`: how Agent Coordination looks for the tool. The mail guide is the only guide in it.
- `head-program-tools`: a program's selection with `mail_gmail` in `tools`.
- `head-only-mail`, `program-only-mail`: only the mail tool, asked on the Fonso's scope and on its program's.
- `head-direct-named`: with `mail_gmail` in `direct` the whole request is refused, on purpose.
- `role-describe`: doesn't list `mail.read/v1` yet, because it is listed only where the mail tool is enabled.
