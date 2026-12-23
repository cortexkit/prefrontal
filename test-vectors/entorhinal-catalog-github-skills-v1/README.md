# Entorhinal GitHub skill install-set vectors

Unmodified served vectors from Entorhinal commit `4a163a8a`, originally in
`test-vectors/catalog-github-skills-v1/`. The upstream README is preserved as
`UPSTREAM-README.txt`. The SHA-256 of `SHA256SUMS` is
`7cd86f1ae1729bf12cf34798d6d549ec0b46548dbaba6d0c9f169259c9fc8bf2`.

`consumer.json` supplies the two consumer requests and replies, and `install.json`
supplies the ready and degraded install-generation replies. The rollout sample
shows Entorhinal's fleet gate: every computer must advertise `catalog.install.github`
in its shared-operation list before Entorhinal can write a GitHub install entry.
