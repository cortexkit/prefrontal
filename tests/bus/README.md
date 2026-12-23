# Message bus tests

These tests run Prefrontal's use of the NATS message bus against a real `nats-server`. They are in the crate `prefrontal-bus-rig`. From the repository root:

```sh
cargo nextest run --locked -p prefrontal-bus-rig -E 'not test(/a1_supervised_nats_restart/)'
```

## What you need

`nats-server` 2.10 or newer, either on `PATH` or named by `CK_NATS_SERVER_BIN`. Each test starts its own server on a free local port with its own storage folder. `scripts/ci/install-nats-server.sh` installs the version CI uses.

Without a suitable server, the tests in `live_events.rs` fail. The other tests that need one print why they skipped and pass.

The command above leaves out one test, which builds and runs a real Subconscious daemon. It needs a checkout of [Subconscious](https://github.com/cortexkit/subconscious) in a folder named `subconscious` beside this repository. With that checkout, `bash tests/bus/run.sh` runs every test.

## What they show

| Test file in `crates/prefrontal-bus-rig/tests/it/` | What it checks |
|---|---|
| `a1_supervised_lifecycle.rs` | The daemon stops a supervised `nats-server` with SIGTERM and waits for it, instead of killing it. |
| `live_acceptance.rs` | Every durable consumer receives its messages and continues after a restart. A client without a registry entry can't publish. A refused publish is told apart from a stopped server. The generated permissions match `tests/grants/permission_golden.txt`, and the server allows and refuses accordingly. |
| `live_events.rs` | Event publishing, pulling and eviction, and ordered consumers with the permissions a client has. |
| `live_revocation.rs` | A revoked or expired user credential is disconnected and can't connect again. |
| `acceptance_contract.rs` | The rig's own rules, without a server: no result counts before the streams, consumers and credentials are set up, and a skip needs a reason. |

`src/provisioning.rs` creates the streams, consumers, registry entries and credentials the tests use. It stands in for the bus module, so these tests don't cover the real bus module, the vault that signs its credentials or a link between two computers.
