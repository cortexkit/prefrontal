# Flow-install card fixtures

- `flow-install-card-scope-v1.json` is the current agent-authored projection, using `{"scope":"<scope_ref>"}`. Core resolves the agent and routing session from its own scope record. The phone card's `Author` row displays the resolved registry name followed by `(verified)`, while `flowInstall.author` retains the raw scope reference. The phone app should update its pinned fixture to this file because those author values changed; the phone card schema did not.
- `flow-install-card-local-v1.json` is the local-author projection. Its subject contains only the label `unverified local caller`, without `agentId` or `headAgentId`.
- `flow-install-card-operator-v1.json` is the operator-author projection. Its subject contains only the label `operator`, without agent IDs.

Local and operator cards belong in the phone's top-level “Needs your approval” group, not under the digest sink agent. The digest sink is the agent selected to receive the flow's digests. Core retains the session where that agent runs for internal routing but does not send a consent-outcome notice there, since the agent did not request the install. The requester still receives the outcome through `elicitation.answers`. Scope-authored cards retain their agent IDs and head notices.

The card's `prompt` is a short question, `Install the flow “<title>”?` when the manifest carries a `title` Basal accepts, otherwise `Install the flow <id> (version <n>)?`. The manifest's `purpose` appears only at the start of the `Summary` preview (and as the `Purpose` fact). The `prompt` line of all three projections was edited by hand to that form; nothing else in them changed.

The projections are frozen comparison inputs. The code that built these cards has moved out of this repository, so no test here rewrites them.
