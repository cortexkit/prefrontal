# Settings reference

This page lists the settings and environment variables that Prefrontal reads, and the configuration it keeps in its own store. `~` is your home folder and `<root>` is a project's or workspace's root folder. [The user guide](module/prefrontal.md) explains what the features do.

## Files and precedence

Settings are in `prefrontal.jsonc`:

- **User:** `$XDG_CONFIG_HOME/cortexkit/prefrontal.jsonc`, or `~/.config/cortexkit/prefrontal.jsonc`.
- **Workspace and project:** `<root>/.cortexkit/prefrontal.jsonc` in the root of a registered workspace or project.

The [Subconscious](https://github.com/cortexkit/subconscious) daemon reads these files and delivers the result to Prefrontal, so a change applies without a restart. Prefrontal never reads the files itself. If the daemon has no managed settings, Prefrontal uses its defaults. If the daemon gives no answer within 15 seconds of a start, that start fails and the daemon tries it again.

A project's setting wins over its workspace's, and that over yours. Objects merge key by key. A list replaces the whole list below it, even if it's empty. An unknown key or a value out of bounds refuses the whole file, and the last good settings stay in force. If your own file is still refused when Prefrontal starts again, it goes on with your last good settings, or with the defaults and remote execution off if there are none. A project whose file is refused at that point runs on your settings until you correct it, but no command or install runs in its worker checkouts: the file may be what turns them off. `diagnostics.findings` names the refused file and the reason, and a corrected file applies by itself.

`ck-prefrontal --check-config` checks the user file and names what to correct; it doesn't change the file.

## Settings

"Set by" names the files a setting may be in. The [JSON schema](../crates/prefrontal-core-module/schema/prefrontal.schema.json) is the source of this table.

| Setting | Values | Default | Set by | What it does |
|---|---|---|---|---|
| `$schema` | string | none | user | Editor schema URI. |
| `artifacts.max_mb` | number, above 0 | `1024` | user | The largest file, in megabytes, that a Fonso can share as an artifact or picture. |
| `athena.rigor.user_ceiling` | one of `r1`, `r2`, `r3` | `"r2"` | user, workspace, project | The most verification a new campaign may add. `r1` allows no separate checks. `r2` allows a check after each task. `r3` also allows a final review of the combined result. |
| `attachments.max_mb` | number, above 0 | `20` | user | The largest file, in megabytes, that you can upload from your phone. |
| `autonomy.level` | number, 0 to 1 | `0` | user, workspace, project | What happens if you don't answer a question. At 0 a Fonso always waits. Higher values let it use its stated default sooner for decisions that are easy to undo. Actions marked as potentially damaging always wait. A Fonso's own setting takes precedence over this one. |
| `cache.hours` | object | none | user, workspace, project | The daily warming window. Required with `keep_warm: hours`, ignored in the other modes. |
| `cache.hours.from` | string | none | user, workspace, project | Start of the window, `HH:MM`. The window may cross midnight. |
| `cache.hours.to` | string | none | user, workspace, project | End of the window, `HH:MM`. Must differ from the start. |
| `cache.hours.tz` | string | none | user, workspace, project | IANA time zone of the window, for example `Europe/London`. |
| `cache.keep_warm` | one of `auto`, `always`, `hours`, `off` | `"auto"` | user, workspace, project | Whether runners keep an idle Fonso's prompt cache warm. See [Session cache policy](#session-cache-policy). Doesn't apply to workers. |
| `knowhow.api_key` | object | none | user | Vault reference to the endpoint's key, `{"vault_ref": "apikey:<name>"}`. The key itself never goes in settings. |
| `knowhow.endpoint` | string | none | user | Embeddings URL for `openai-compatible`. |
| `knowhow.max_input_tokens` | integer, at least 1 | none | user | The most tokens the endpoint accepts in one input. Longer skill text is cut. Required for `openai-compatible`. |
| `knowhow.model` | string | none | user | Model name sent to that endpoint. |
| `knowhow.provider` | one of `synapse`, `openai-compatible`, `off` | `"synapse"` | user | Where the vectors for skill search come from: `synapse` (on this computer), `openai-compatible` (a service you choose, which receives search terms and skill text and may cost money) or `off` (word matching only). |
| `knowhow.semantic_ranking` | boolean | `true` | project | `false` keeps this project's searches and skill text away from the vector service. |
| `notices.decision_wait_minutes` | integer, at least 0 | `180` | user | How long a Fonso's question waits for your answer before you get a reminder. |
| `notices.quiet_hours` | object | none | user, workspace, project | Local clock window during which worker notices and question reminders wait. Needs both `start` and `end`. |
| `notices.quiet_hours.end` | string | none | user, workspace, project | End of quiet hours in this computer's local time, `HH:MM`. |
| `notices.quiet_hours.start` | string | none | user, workspace, project | Start of quiet hours in this computer's local time, `HH:MM`. |
| `plans.apply_at_next_view` | boolean | `true` | user | When a change to a Fonso's tools or instructions has waited the time below, it applies at the next context reduction. Turn this off to apply it only when the prompt cache is rebuilt anyway, which can take days. |
| `plans.apply_at_next_view_after_hours` | number, at least 0 | `6` | user | How long a change waits for a free moment before it applies at the next context reduction. 0 applies it at the next context reduction. |
| `release_branches` | list of strings | none | project | Branches that count as shipped, besides the default branch. See [Release branches](#release-branches). |
| `remote_exec.default_demand` | string | none | user, workspace, project | The build server used when a remote run doesn't name one, for example `linux`. |
| `remote_exec.enabled` | boolean | off | user, workspace, project | Lets workers run builds and tests on your build servers, which sends them a copy of the project. A workspace or project can only turn this off. See [Remote builds and tests](#remote-builds-and-tests). |
| `remote_tools.enabled` | boolean | `false` | user, project | Lets Fonsos use tools on your other paired computers. A project can only turn this off. See [Tools on paired computers](#tools-on-paired-computers). |
| `session_retention.athena` | integer, 0 to 3650 | `30` | user, workspace, project | How many days the chats of Athena reviews and spec campaigns are kept. 0 keeps none. |
| `session_retention.masons` | integer, 0 to 3650 | `30` | user, workspace, project | How many days a finished worker's chat, instructions and run record are kept. 0 deletes them soon after the work is settled. |
| `session_retention.sidekicks` | integer, 0 to 3650 | `30` | user, workspace, project | How many days a sidekick's chats are kept. 0 keeps none. |
| `workers.build_jobs` | integer, 0 to 1024 | none | user | Development only. The most Rust compilers that run at the same time across all worker checkouts. 0 or no value means no limit. See [Local Rust limits](#local-rust-limits). |
| `workers.compaction` | boolean | `true` | user, workspace, project | New coding workers use Magic Context to shorten long conversations when the runner supports it. Existing conversations keep their original mode. |
| `workers.max_depth` | integer, at least 1 | `3` | user | How many levels of workers can start their own workers. At 1 only the Fonso can start workers. |
| `workers.max_running` | integer, above 0 | none | user, workspace, project | The most coding workers that run at the same time in one project. Further launches wait. See [Worker limit](#worker-limit). |
| `workers.stall.no_progress_minutes` | integer, 1 to 10080 | `120` | user, workspace, project | A worker that shows no activity, commit or file change for this long causes a notice to the Fonso. The worker keeps running. |
| `workers.stall.renotify_minutes` | integer, 1 to 10080 | `120` | user, workspace, project | The shortest time before the same stalled worker causes another notice. |
| `workers.stall.tool_call_minutes` | integer, 1 to 10080 | `30` | user, workspace, project | When one tool call runs longer than this, the Fonso gets a notice. The worker keeps running. |
| `workers.test_threads` | integer, 0 to 1024 | none | user | Development only. Rust test threads per worker, at most 256. See [Local Rust limits](#local-rust-limits). |
| `worktrees.cleanup.build_output.enabled` | boolean | `true` | user | Deletes build folders such as `target` and `node_modules` from finished workers' checkouts, to save disk space. |
| `worktrees.cleanup.inactive_minutes` | number, at least 0 | `60` | user | How long the checkout of a stopped worker that delivered nothing stays. Its branch is kept. 0 turns this timer off. |
| `worktrees.hydrate.enabled` | boolean | `true` | user, workspace, project | Gives each new worker checkout its Node packages, copies of folders such as `.venv`, and the files your repository's `.worktreeinclude` lists. On disks without fast copies this takes time and space for every worker. See [Node packages](#node-packages). |
| `worktrees.pool.size` | integer, at least 0 | `0` | user | How many worker checkouts are prepared in advance. 0 prepares none. |
| `worktrees.prepare` | list of strings | none | user, workspace, project | Commands that run in each new worker checkout before the worker starts. Not set: detected from the repository. An empty list runs none. See [Preparing a checkout](#preparing-a-checkout). |
| `worktrees.review_grace_hours` | number, at least 0 | `12` | user | How long a worker's checkout stays after it delivers, so the Fonso can review it. |
| `worktrees.root` | string | none | user | Folder for the workers' checkouts. `auto` or no value uses `cortexkit/alfonso/worktrees` in the data folder. |

### Chat retention

`session_retention` sets how many days a runner keeps the chat of finished delegated work: `masons` for coding workers, `athena` for Athena reviews and spec campaigns with their evidence gathering, `sidekicks` for sidekick research. `masons` sets how many days a finished worker's chat, instructions and run record are kept. 0 deletes them soon after the work is settled. For the other two, 0 deletes the chat when the work ends. A runner keeps a chat no longer than its own limit. A change applies to chats that start after it, on runners that support retention. A change counts at once for the instructions and run records of work that has already finished; a chat keeps the number it started with.

### Session cache policy

- `off`: never warm.
- `hours`: warm only inside the daily `hours` window.
- `always`: warm until the runner's own limit.
- `auto`: the runner decides when warming is worth it.

```jsonc
{
  "cache": {
    "keep_warm": "hours",
    "hours": { "from": "09:00", "to": "19:00", "tz": "UTC" }
  }
}
```

A project can select `off` while it inherits a window from your file. Prefrontal sends the policy only to runners that list `cache_policy` in `role.describe`; other runners keep their own behaviour. How long a cache lives isn't a setting.

### Release branches

Set `release_branches` in the repository's own file if you deploy from branches other than the default one:

```jsonc
{ "release_branches": ["release/train", "stable"] }
```

A finished change counts as shipped when its commit is in the default branch, in a listed local branch, in the last fetched state of their upstreams, or in any branch that has been pushed. Names are local branch names without wildcards. Prefrontal never fetches. The check reports unshipped work 12 hours after it was settled. The Fonso that owns the work hears of each change once, in at most one notice a day.

### Remote builds and tests

`remote_exec` lets workers run commands on a build server through AFT's `bash` tool:

```jsonc
{ "remote_exec": { "enabled": true, "default_demand": "linux" } }
```

[The example file](../assets/alfonso-remote-exec.example.jsonc) holds the same settings with comments. Only the user file can turn this on, because it sends source code to another computer. A command runs remotely only when the call names a server, for example `bash({command: "cargo check", runon: "linux"})`. `default_demand` fills in a call that names none; it never moves an ordinary call to a server. A worker keeps the settings it started with.

### Tools on paired computers

With `remote_tools.enabled` in the user file, a Fonso can list your paired computers with the `machines` tool and pass `machine` to a tool that its provider marks as usable from another computer. Without `machine` the tool runs here. Workers don't get this feature. The change reaches a Fonso when its tools are next rebuilt.

### Worker limit

`workers.max_running` counts coding workers only, not sidekicks or reviewers. All folders of one project share the count. A launch above the limit waits in a queue that survives restarts, in order, and starts when a place is free. `work show` says why it waits, for example `queued: project cap 3 reached (3 running)`. Lowering the limit doesn't stop running workers.

### Local Rust limits

These two settings are for developing Rust projects on this computer. Without them, Prefrontal leaves the number of compilers and test threads to the build tools.

```jsonc
{ "workers": { "build_jobs": 6, "test_threads": 4 } }
```

- `build_jobs` limits the compilers that run at the same time across all worker checkouts. Prefrontal writes a small `rustc` wrapper into the Cargo configuration of the folder above each worker checkout; the wrapper waits for a free place and then starts the compiler. Your repository's own `.cargo/config.toml` isn't changed. The places are lock files in `cortexkit/alfonso/worktrees/.build-slots` in the data folder. A compiler that waits for a minute says so in the build output.
- `test_threads` sets `RUST_TEST_THREADS` and `NEXTEST_TEST_THREADS` for the worker's checkout. If only `build_jobs` is set, the default is two thirds of it, at least 1.

### Preparing a checkout

#### Node packages

If `worktrees.hydrate.enabled` is on, a new worker checkout gets its `node_modules` before any prepare command runs:

1. The packages of a worker that has finished, if they fit exactly: the same lockfile, `package.json` files, local packages, package manager and version. They are moved, not copied.
2. On macOS, a clone of an install that Prefrontal has checked and whose lockfile is the same.
3. Otherwise, a fresh install from the lockfile.
4. If that install fails, for example because the computer is offline, a copy of the `node_modules` in your main checkout. The lockfile and the `package.json` files must be the same. Nobody checked these packages against the lockfile, and the worker's brief says so.

For step 1, Prefrontal keeps at most two sets of packages per project beside the project's worker checkouts, each for at most three days, and none while less than 60 GB of the disk are free.

The copy of step 4 is the worker's own: its changes don't reach your main checkout. No copy is made if packages are known to be missing, if a link in it leads into your main checkout, or with Yarn's Plug'n'Play. The worker then starts without packages, and its brief says why. An empty `worktrees.prepare` list turns the install off, but if no verified clone is available, the same copy rules apply.

#### Commands

`worktrees.prepare` replaces the detected commands with your own list:

```jsonc
{ "worktrees": { "prepare": ["bun install --frozen-lockfile", "bun run build"] } }
```

Without it, a `package.json` with a lockfile selects the install command, in this order:

| Lockfile | Command |
|---|---|
| `bun.lock`, `bun.lockb` | `bun install --frozen-lockfile` |
| `pnpm-lock.yaml` | `pnpm install --frozen-lockfile` |
| `yarn.lock` | `yarn install --immutable`, or `--frozen-lockfile` for Yarn 1 |
| `package-lock.json`, `npm-shrinkwrap.json` | `npm ci` |

The repository's `build` script also runs when a package's `main`, `module` or `exports` points into `dist/`. Repositories without a `package.json` get no command.

All commands together have ten minutes. A failed command stops the launch with `worktree_prepare_failed`, its exit status and the end of its output. A failed build step doesn't: the worker starts, and its brief names the failure. A detected command whose tool isn't installed is skipped.

Your own commands also run if the install of the Node packages failed. A failed command then doesn't stop the launch: the commands after it don't run, and the worker's brief names the failure and what was left out. If the packages were copied, a command that only repeats the install, such as `bun install --frozen-lockfile`, is left out. The detected build runs only if there are packages.

### Worker stall watchdog

Prefrontal checks every running worker once a minute. It tells the worker's owner when a tool call runs longer than `workers.stall.tool_call_minutes`, or when the worker shows no activity, commit or file change for `workers.stall.no_progress_minutes`. The notice names the tool, its process and the last commit and file change. It repeats at most once per `workers.stall.renotify_minutes`, and waits during quiet hours. A compiler that waits for a `workers.build_jobs` place isn't a stall. Prefrontal never stops a worker because of these rules.

## Models and accounts

Which models and accounts are used is decided by [Striatum](https://github.com/cortexkit/striatum), not by a setting on this page. See [Striatum's settings](https://github.com/cortexkit/striatum/blob/main/docs/settings.md).

## Environment variables

Prefrontal reads these at startup or when it needs them. Set them for the `ck-prefrontal` process and restart it after a change.

| Variable | Default | What it does | Code |
|---|---|---|---|
| `HOME` | none | Base of the fallback folders below, and of your persona and skill folders. | `crates/prefrontal-base/src/lib.rs`, `user_home` |
| `XDG_CONFIG_HOME` | `~/.config` | Folder that holds `cortexkit/prefrontal.jsonc`. | `crates/prefrontal-ground/src/core_config/paths.rs` |
| `XDG_DATA_HOME` | `~/.local/share`; on Windows `%LOCALAPPDATA%` | Folder that holds `cortexkit/prefrontal`, with the store, artifacts and logs, and the workers' checkouts. | `crates/prefrontal-ground/src/artifacts_v2.rs`, `artifact_store_location` |
| `PREFRONTAL_ARTIFACT_STORE_DIR` | `cortexkit/prefrontal/artifacts` in the data folder | Folder for artifact files. | `crates/prefrontal-ground/src/artifacts_v2.rs`, `artifact_store_location` |
| `PREFRONTAL_ATTACHMENT_SPOOL_DIR` | `cortexkit/prefrontal/attachments` in the data folder | Folder for uploads that aren't finished or adopted yet. | `crates/prefrontal-ground/src/attachments/queries.rs` |
| `PREFRONTAL_WORKTREE_ROOT` | none | Folder for worker checkouts when `worktrees.root` isn't set. | `crates/prefrontal-ground/src/worktree.rs`, `WorktreesConfig` |
| `PREFRONTAL_REVIEW_PACKAGE_TOKEN_BUDGET` | `30000` | How many tokens of changed code a delivery review shows in full. A value that isn't a positive whole number is ignored. | `crates/prefrontal-ground/src/delivery_review.rs`, `DEFAULT_REVIEW_PACKAGE_TOKEN_BUDGET` |
| `PREFRONTAL_CORE_PROJECTS_REGISTRY` | enabled | `disabled` turns off project and workspace lookup in Entorhinal. | `crates/prefrontal-ground/src/projects_consumer.rs`, `ProjectsRegistryConfig` |
| `TZ` | the system's time zone, else `GMT` | Time zone named in an agent's instructions. | `crates/prefrontal-runners/src/persona/context/dispatch.rs` |
| `LANG`, then `LC_ALL` | `en-US` | Language named in an agent's instructions. | `crates/prefrontal-runners/src/persona/context/dispatch.rs` |

The daemon passes the launch credentials in variables that start with `SUBC_`. Prefrontal removes them from every process it starts for an agent (`crates/ck-prefrontal-harness/src/executor.rs`, `DAEMON_CREDENTIAL_ENV`).

## Values in the store

Some values have no setting. They are rows of the `module_config` table, which no operation writes:

| Row | Default | What it does | Code |
|---|---|---|---|
| `llm_attempt_retention_days` | 7 | Days that the requests and replies of finished model calls are kept. | `crates/prefrontal-campaign/src/consult/runtime/admission.rs`, `load_consult_retention_days` |
| `consult_child_retention_days` | 14 | Days that the other records of a finished consult are kept. The list of models that a review didn't choose shrinks to counts after at most 3 days. | same |
| `projects_registry` | enabled, through the daemon's own connection | Replaces the project lookup set by `PREFRONTAL_CORE_PROJECTS_REGISTRY`. | `crates/prefrontal-core-module/src/manager_runtime/startup_projects.rs` |

## Approval policy

`policy.set` stores a rule for one approval gate, and `policy.resolve` answers with the most specific one: agent, then project, then workspace, then global. The only domain is `approval`, with the verdicts `allow`, `deny` and `ask`. Without a rule the answer is `deny`; for an unknown domain it is `deny_unknown_domain`. A rule records who wrote it. (`crates/prefrontal-core-store/src/policy_domain.rs`)

## Agent records

These values are stored per agent and changed with operations, not in a file:

| Value | Changed with |
|---|---|
| Role (`assistant`, `workspace_head`, `head` or `hiree`), project and workspace | `agent.create` |
| Name | `agent.create`, `agent.rename` |
| Short tag | `agent.create`, `agent.update_tag` |
| Labels | `agent.set_labels` |
| Persona | `agent.create`, `agent.set_persona`, `persona.save_for_agent` |
| Picture | `agent.set_avatar` |
| GitHub identity: a GitHub App or a user token, each with a reference to the credential in the vault | `agent.set_github_identity` |

See [agent registry](specs/agent-registry.md) for the rules. (`crates/prefrontal-runners/src/agent_registry_ops.rs`)

## Persona files

Personas normally come from the installed catalog. A persona can also be a folder with a `PERSONA.md`. Prefrontal reads these folders from least to most specific, and a more specific file may change only some fields:

1. `cortexkit/prefrontal/personas/registry/<persona>/` in `~/.local/share`
2. `~/.config/cortexkit/personas/<persona>/`
3. `~/.config/cortexkit/workspaces/<workspace>/personas/<persona>/`
4. `<root>/.cortexkit/personas/<persona>/`
5. `~/.config/cortexkit/agents/<agent>/personas/<persona>/`

On Windows, `%APPDATA%\cortexkit` takes the place of `~/.config/cortexkit`, and `%LOCALAPPDATA%` that of `~/.local/share`; `XDG_CONFIG_HOME` and `XDG_DATA_HOME` move them. On macOS and Linux these two variables don't move persona files.

Flow packages that a persona of level 2, 3 or 4 names are in a `flows/` folder beside `personas/`.

An edit has no effect until `persona.flush` activates it; `persona.check` only validates. A failed flush leaves the previous version in force.

The front matter of `PERSONA.md`:

| Field | Values |
|---|---|
| `name` | Required. The folder's name. |
| `version` | Required. A positive whole number. |
| `display_name` | Required. |
| `lifecycle` | Required: `seat`, `hire` or `both`. Doesn't change how a persona is used. |
| `routing.iq`, `routing.eq` | Required. Whole numbers from 0 to 100: how capable a model the persona asks for. |
| `tools` | Required, may be empty. Tool permission ids. |
| `identity.source` | Required: `registry`. |
| `activation.target`, `activation.name`, `activation.contexts` | Required. `agent` or `role`, its name, and the pairs of `model_family` and `harness` it's for. `any` matches all. |
| `model_recommendations` | Lists of `models`, `providers` and `families`, best first. |
| `skills` | List of `id` and `injection` (0, 1 or 2). |
| `fragments`, `disabled_blocks` | Named parts of the prompt to add or leave out. |
| `requires` | Requirements on the computer. A persona with this field can't be activated. |
| `extends.role`, `extends.tier` | The same persona at another level to build on. |
| `release` | Semantic version. |

(`crates/prefrontal-runners/src/persona/manifest.rs`, `crates/prefrontal-runners/src/persona/catalog/loader.rs`)

Worker roles have no such files. They come from the installed catalog, or from `role_base/` in the program. (`crates/prefrontal-runners/src/persona/role/roots.rs`)

## Skill folders

A skill is a folder with a `SKILL.md`. Prefrontal reads the folders again for each search. If two skills have the same id, the first one in this list wins:

1. `<root>/.agents/skills/<id>/`
2. `<root>/.cortexkit/skills/<id>/`
3. `~/.agents/skills/<id>/`
4. `~/.cortexkit/skills/<id>/`

The front matter needs `name` (or `title`) and `description` (or `oneliner`), and may have `keywords`. Other files, such as `scripts/` and `references/`, may be beside it. (`crates/prefrontal-ground/src/knowhow.rs`)

A private persona can name a skill folder by its bare `knowhow` id, without a package requirement or a digest. The editor offers home folders in Add; you can also enter a project folder's name by hand. A pinned or mandatory entry adds the usual `knowhow` pointer to the plan, while a search entry is available through `knowhow` without a plan pointer. The name travels with the persona, but the file stays on this computer and is read as needed. If the folder is missing, its row shows that it isn't installed and the persona still works. A persona that names a folder this way can't be published to the Catalog.

## Phone notifications

Prefrontal asks Callosum for the paired phones before every notification (`callosum.push_targets_read`), encrypts the content for each phone, and gives it to Callosum to send (`callosum.push_submit`). It holds no key of the push service. If the phones can't be read, nothing is sent. A phone without a route is skipped. After a temporary failure Prefrontal waits at least 60 seconds before the next notification to that phone, and it doesn't repeat a notification that may have arrived. (`crates/prefrontal-ground/src/push_sender.rs`, `crates/prefrontal-ground/src/callosum_consumer.rs`)
