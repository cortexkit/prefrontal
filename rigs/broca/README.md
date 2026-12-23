# Broca rig

`driver.test.ts` checks what a worker session on Broca must deliver: its own session and worktree, one durable result with the delivery JSON, a valid commit reachable on its branch, a work item id, and one notice that starts its parent's next turn. The result names `broca` as the runner that did the work. The test also checks that file and shell tools can't leave the worktree, and that a request over three folders runs concurrently.

Run with `bun test rigs/broca/driver.test.ts`.
