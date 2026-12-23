# Room repair v1

These request/reply exchanges come from route admission and room dispatch in
prefrontal, using fixed room IDs. They are not hand-built app replies.

`rooms.repair` takes `roomId` on a route that prefrontal recognizes as the
person using the Alfonso apps. The caller cannot claim that identity in the
request or choose the type of repair.

| File | Result |
| --- | --- |
| `collided-read.json` | `rooms.read_for_user` returns the local copy with `snapshot.room.hubFault: "collided"`. |
| `gapped-list.json` | `rooms.list_for_user` keeps gapped rooms in its `rooms` array, with `hubFault: "gapped"` on each affected row. The result is now an envelope, not a bare array. |
| `gapped-read.json` | `rooms.read_for_user` returns the gapped room's stored events and `snapshot.room.hubFault: "gapped"`. |
| `kept-local.json` | The owner kept all history and made the room local to this computer. |
| `rebuilding-copy.json` | Prefrontal durably started rebuilding a foreign-owned copy. The reply does not mean replay is finished. |
| `healthy-refusal.json` | The room is not marked collided or gapped. |
| `in-progress.json` | The copy already has a repair running. |
| `operator-required.json` | An agent cannot authorize repair by supplying operator fields. |

`canPost` and `canAck` are false while a room has a hub fault. The
list watch treats `hubFault` as an ordinary row change. A `kept_local` repair
clears the fault immediately. A `rebuilding_copy` repair can temporarily remove
the room from the list and return `not_found` on a read until replay recreates
the room's row. Once the row returns, it shows the fault until the rebuild
finishes successfully. Healthy rows and snapshots omit `hubFault`.

The final outcome is reported separately in an operator notice. The bytes of
all sample JSON files are pinned by `SHA256SUMS`.

To regenerate from the repository root:

```sh
UPDATE_ROOM_REPAIR_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/rooms_repair_operator_admission_and_vectors/)'
```
