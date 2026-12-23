// Package logos for the Agent Plugins vectors. They are binary, so they stay
// out of generateFiles, which compares and writes text.
import { createHash } from "node:crypto"
import { crc32 } from "node:zlib"

const SIZE = 512

function chunk(type: string, data: Buffer): Buffer {
  const body = Buffer.concat([Buffer.from(type, "latin1"), data])
  const length = Buffer.alloc(4)
  length.writeUInt32BE(data.length)
  const checksum = Buffer.alloc(4)
  checksum.writeUInt32BE(crc32(body))
  return Buffer.concat([length, body, checksum])
}

function adler32(data: Buffer): number {
  let a = 1
  let b = 0
  for (const byte of data) {
    a = (a + byte) % 65521
    b = (b + a) % 65521
  }
  return b * 65536 + a
}

// Uncompressed deflate blocks, because compressors may change their output
// between versions and these bytes are pinned by hash.
function zlibStored(data: Buffer): Buffer {
  const parts = [Buffer.from([0x78, 0x01])]
  for (let start = 0; start < data.length; start += 0xffff) {
    const block = data.subarray(start, start + 0xffff)
    const header = Buffer.alloc(5)
    header[0] = start + block.length === data.length ? 1 : 0
    header.writeUInt16LE(block.length, 1)
    header.writeUInt16LE(0xffff - block.length, 3)
    parts.push(header, block)
  }
  const checksum = Buffer.alloc(4)
  checksum.writeUInt32BE(adler32(data))
  return Buffer.concat([...parts, checksum])
}

type Options = { size?: number; bitDepth?: 1 | 8; animated?: boolean }

/** A grayscale PNG: a dark square on a light background. */
function png({ size = SIZE, bitDepth = 1, animated = false }: Options = {}): Buffer {
  const header = Buffer.alloc(13)
  header.writeUInt32BE(size, 0)
  header.writeUInt32BE(size, 4)
  header[8] = bitDepth
  const rowBytes = (size * bitDepth) / 8
  const rows = Array.from({ length: size }, (_, y) => {
    // The first byte of a row selects its filter; 0 means none.
    const row = Buffer.alloc(rowBytes + 1, 0xff)
    row[0] = 0
    if (y >= size / 4 && y < (size * 3) / 4) row.fill(0, 1 + rowBytes / 4, 1 + (rowBytes * 3) / 4)
    return row
  })
  const animation: Buffer[] = []
  if (animated) {
    const control = Buffer.alloc(8)
    control.writeUInt32BE(1, 0)
    const frame = Buffer.alloc(26)
    frame.writeUInt32BE(size, 4)
    frame.writeUInt32BE(size, 8)
    frame.writeUInt16BE(1, 20)
    frame.writeUInt16BE(10, 22)
    animation.push(chunk("acTL", control), chunk("fcTL", frame))
  }
  return Buffer.concat([
    Buffer.from("\x89PNG\r\n\x1a\n", "latin1"),
    chunk("IHDR", header),
    ...animation,
    chunk("IDAT", zlibStored(Buffer.concat(rows))),
    chunk("IEND", Buffer.alloc(0)),
  ])
}

export const ICON_PATH = "assets/icon.png"
export const ICON_MAX_BYTES = 262_144
export const VALID_ICON = png()

/** Existing cases that carry the standard icon. */
export const CASES_WITH_ICON = ["valid-skills-only", "valid-skill-name-yes", "invalid-ck-capability-without-mcp"]

type IconRefusal = { name: string; path: string; content: Buffer; document: string; reason: string }

const badIcon = (name: string, content: Buffer): IconRefusal => ({
  name: `invalid-icon-${name}`, path: ICON_PATH, content, document: ICON_PATH, reason: "icon_invalid",
})

/** Each case replaces or adds one file in `valid-skills-only`. */
export const ICON_REFUSALS: IconRefusal[] = [
  badIcon("not-png", Buffer.from("This file is text, not an image.\n")),
  badIcon("dimensions", png({ size: 256 })),
  badIcon("animated", png({ animated: true })),
  // The header is intact, so a check that reads only the dimensions accepts it.
  badIcon("cut-off", VALID_ICON.subarray(0, VALID_ICON.length / 2)),
  badIcon("too-large", png({ bitDepth: 8 })),
  { name: "invalid-assets-other-file", path: "assets/banner.png", content: VALID_ICON, document: "assets/", reason: "unsupported" },
]

const DERIVED_FROM = "valid-skills-only"

type Read = (path: string) => Buffer
type Pin = { path: string; sha256: string; bytes: number }

const json = (value: unknown) => Buffer.from(`${JSON.stringify(value, null, 2)}\n`)

/** `case`'s committed manifest, with the given members added or replaced. */
function manifest(read: Read, name: string, members: Record<string, Buffer>): Buffer {
  const envelope = JSON.parse(read(`${name}/ck.json`).toString("utf8")) as { files: Pin[] }
  const pins = Object.entries(members).map(([path, content]) => ({ path, sha256: createHash("sha256").update(content).digest("hex"), bytes: content.length }))
  const files = [...envelope.files.filter((file) => !Object.hasOwn(members, file.path)), ...pins]
  return json({ ...envelope, files: files.sort((a, b) => (a.path < b.path ? -1 : 1)) })
}

/** Every file these cases need, by path below the suite. `read` returns a committed file. */
export function iconFiles(read: Read): Record<string, Buffer> {
  const files: Record<string, Buffer> = {}
  for (const name of CASES_WITH_ICON) {
    files[`${name}/${ICON_PATH}`] = VALID_ICON
    files[`${name}/ck.json`] = manifest(read, name, { [ICON_PATH]: VALID_ICON })
  }
  for (const { name, path, content, document, reason } of ICON_REFUSALS) {
    const members = { [ICON_PATH]: VALID_ICON, [path]: content }
    for (const shared of ["plugin.json", "skills/meeting-notes/SKILL.md"]) files[`${name}/${shared}`] = read(`${DERIVED_FROM}/${shared}`)
    for (const [member, bytes] of Object.entries(members)) files[`${name}/${member}`] = bytes
    files[`${name}/ck.json`] = manifest(read, DERIVED_FROM, members)
    files[`${name}/expected.json`] = json({ ok: false, status: 422, error: { code: "manifest_invalid", detail: { document, field: "", reason } } })
  }
  return files
}
