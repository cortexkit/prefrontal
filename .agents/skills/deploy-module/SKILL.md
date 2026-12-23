---
name: Deploy a module
description: Build the native module, pre-warm its runtime, then restart the supervisor so the new child is adopted.
keywords: deploy, module, prewarm, supervisor, restart, daemon, binary, rollout
---
# How do I deploy a module?

Deploy the module as a supervised child, not as an ad-hoc process. Build the intended binary from the repository, verify the package-scoped gate, and place it where the supervisor's module catalog expects it.

## Safe sequence

1. Build the module and run its focused tests or probe against the same checkout.
2. Pre-warm the runtime before switching traffic. This catches missing dynamic libraries, stale path dependencies, invalid manifests, and storage or route binding failures while the old child is still serving.
3. Confirm the pre-warm health report and manifest include the expected module id and operations.
4. Restart the supervisor. The supervisor must launch the new child and rebind its connection; do not merely kill the old child and run the binary in a shell.
5. Probe the route after restart, then inspect logs and the health report for the new child. Verify the old child is gone and the store lease belongs to the replacement.

If pre-warm or the post-restart probe fails, keep the old deployment when the supervisor supports rollback. Fix the binary, manifest, path, or dependency problem before retrying. A module that starts but does not register its advertised operations is not a successful deployment.
