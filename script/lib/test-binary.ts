import { copyFileSync, mkdirSync, mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { basename, join } from "node:path"

/** A short-lived dev/smoke exec must not impersonate a production fleet process. */
export function withTestBinary<T>(source: string, run: (executable: string) => T): T {
  const root = join(tmpdir(), "prefrontal-tests", "dev-binaries")
  mkdirSync(root, { recursive: true })
  const scratch = mkdtempSync(join(root, "exec-"))
  const name = basename(source).replace(/^ck-/, "ckdev-")
  const executable = join(scratch, name)
  try {
    copyFileSync(source, executable)
    return run(executable)
  } finally {
    rmSync(scratch, { recursive: true, force: true })
  }
}
