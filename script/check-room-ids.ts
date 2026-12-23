import { Database } from "bun:sqlite"
import { resolve } from "node:path"
import { pathToFileURL } from "node:url"

type RoomId = { id: string; kind: "channel" | "meeting" }

function listRoomIds(storePath: string): RoomId[] {
  const url = pathToFileURL(resolve(storePath))
  url.searchParams.set("mode", "ro")
  // Bun's Linux SQLite build needs the URI flag explicitly.
  const SQLITE_OPEN_READONLY = 0x01
  const SQLITE_OPEN_URI = 0x40
  using db = new Database(url.href, SQLITE_OPEN_READONLY | SQLITE_OPEN_URI)
  db.exec("PRAGMA busy_timeout=5000")
  return db.query<RoomId, []>(`
    SELECT room_id AS id, mode AS kind FROM rooms
    WHERE mode IN ('channel', 'meeting') ORDER BY room_id COLLATE BINARY
  `).all()
}

async function readRoomIds(path: string): Promise<Set<string>> {
  const rows: unknown = await Bun.file(path).json()
  if (!Array.isArray(rows)) throw new Error(`${path} is not a room ID list (expected a JSON array)`)
  const ids = new Set<string>()
  for (const row of rows) {
    if (!row || typeof row.id !== "string" || !row.id || !["channel", "meeting"].includes(row.kind)) {
      throw new Error(`${path} has an entry that is not a room ID`)
    }
    ids.add(row.id)
  }
  return ids
}

async function main(args: string[]): Promise<number> {
  if (args.length === 1) {
    console.log(JSON.stringify(listRoomIds(args[0]), null, 2))
    return 0
  }
  if (args.length === 2) {
    const [left, right] = await Promise.all(args.map(readRoomIds))
    const duplicates = Array.from(left).filter((id) => right.has(id)).sort()
    if (duplicates.length === 0) return 0
    console.error("room IDs present in both stores (these rooms would collide on the hub):", JSON.stringify(duplicates))
    return 1
  }
  console.error("usage: bun script/check-room-ids.ts <store.db>  (prints this computer's room IDs as JSON)\n       bun script/check-room-ids.ts <first.json> <second.json>  (compares two computers' lists)")
  return 2
}

try {
  process.exitCode = await main(Bun.argv.slice(2))
} catch (error) {
  console.error("could not check room IDs:", error instanceof Error ? error.message : error)
  process.exitCode = 2
}
