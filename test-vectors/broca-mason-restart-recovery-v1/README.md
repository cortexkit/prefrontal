# Mason terminal report recovery after restart

`terminal-without-report.json` models a running task whose prompt effect was
already pruned and whose run reached a terminal state while the process was
down. The persisted send and run anchors match the completed effect tombstone.
The terminal `run.status` includes a `mason_result` submission, but the task
has no saved submission or delivery declaration yet.

The restart test reopens the store and drains the anchored run. It expects one
submission and one delivery declaration sourced from that terminal report,
without treating the pruned prompt as a new send.
