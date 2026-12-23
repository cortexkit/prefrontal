import { expect, test } from "bun:test"
import { chmodSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { basename, join } from "node:path"
import { spawnSync } from "node:child_process"
import { withTestBinary } from "./test-binary"

test.skipIf(process.platform === "win32")("smoke exec copies fleet binary under ckdev name and removes it", () => {
  const root = join(tmpdir(), "prefrontal-tests")
  mkdirSync(root, { recursive: true })
  const scratch = mkdtempSync(join(root, "dev-name-"))
  try {
    const source = join(scratch, "ck-echo")
    writeFileSync(source, "#!/bin/sh\nprintf '%s\\n' \"$1\"\n")
    chmodSync(source, 0o755)
    let placed = ""
    withTestBinary(source, (executable) => {
      placed = executable
      expect(basename(executable)).toBe("ckdev-echo")
      const output = spawnSync(executable, ["live"], { encoding: "utf8" })
      expect(output.status).toBe(0)
      expect(output.stdout).toBe("live\n")
    })
    expect(existsSync(placed)).toBe(false)
  } finally {
    rmSync(scratch, { recursive: true, force: true })
  }
})
