# How Approvals serves the cards and rows about installed modules

Copies from two sample sets of Approvals (`ck-cingulate` 0.77.0), taken before
its release: `consent-requester-prefrontal-v1` and
`permissions-installed-module-v1`. The bytes are unchanged and come from its real
handlers. `key-guard`, the paths and the ids are invented.

| File | What Prefrontal reads from it |
| --- | --- |
| `filing.json` | The members that a card about a module has. |
| `phone-approval-requester-get-reply.json`, `paired-approval-requester-get-reply.json`, `desktop-approval-requester-get-reply.json` | A checked yes from each kind of device. The one from this computer names no device. |
| `decline-requester-get-reply.json` | A no. |
| `replace-old-requester-get-reply.json`, `withdraw-withdraw-reply.json` | A card that closed without an answer. |
| `provider-list.json` | The rows that Approvals takes from `permissions.list`. |
| `revoke-allow.json`, `revoke-deny.json` | How it passes on the removal of a yes and of a no. |

`SHA256SUMS` pins the copies. The test
`module_permissions::tests::served` in `prefrontal-core-module` replays them.
