# Security

## Reporting a vulnerability

Report a vulnerability privately through GitHub's private vulnerability reporting: open this repository's **Security** tab and choose **Report a vulnerability**, or go to https://github.com/cortexkit/prefrontal/security/advisories/new.

Include the affected version or commit, your operating system, the steps that reproduce the problem and what an attacker gains. Remove credentials and private chat content from logs and examples. Please don't open a public issue or pull request for an unpatched vulnerability.

## What prefrontal protects, and what it doesn't

The [user page](docs/module/prefrontal.md#security) describes what prefrontal can reach, what it stores and for how long, who may call it, what leaves the computer, and its known limits. The points that matter most for a report:

- **Callers are identified by the daemon.** Prefrontal takes the calling module, agent and session from the route the [Subconscious](https://github.com/cortexkit/subconscious) daemon opened, never from the request itself. A way to act as another agent, or to reach an operation meant for the person's apps from an agent's session, is a vulnerability.
- **Approvals belong to the person.** A way for an agent, a worker or a project file to answer an approval, or to turn on a permission that only the user's settings may grant, is a vulnerability.
- **Files read for a paired phone or desktop app.** The read covers everything your user account can read, apart from the folders where CortexKit keeps credentials, keys and pairing secrets, and the usual places and file types of others: `.ssh`, `.gnupg`, keychains, OpenCode's sign-in file, and files ending in `.pem`, `.key` or `.p8`. A way past that refusal is a vulnerability.
- **Worker checkouts aren't a sandbox.** The git guards stop a worker from publishing your code by accident. They don't stop a process that works around them on purpose; that takes operating-system isolation.
- **Your own user account is trusted.** A process that runs as you can read prefrontal's store and settings and replace its program. Prefrontal doesn't defend against that.
