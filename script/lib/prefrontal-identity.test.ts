import { expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { DATA_DIRECTORY, LEGACY_MODULE_ID, MODULE_ID, isSelf, prefrontalDataDirectory } from "./prefrontal-identity"

test("operator identity and data directory match the Rust authority", () => {
  const source = readFileSync(new URL("../../crates/prefrontal-core/src/identity.rs", import.meta.url), "utf8")
  const rustModule = source.match(/^pub const MODULE_ID: &str = "([^"]+)";/m)?.[1]
  if (!rustModule) throw new Error("Rust module identity constant is missing")
  expect(rustModule).toBe("prefrontal")
  expect(MODULE_ID).toBe(rustModule)
  expect(source).toContain(`pub const LEGACY_MODULE_ID: &str = "${LEGACY_MODULE_ID}";`)
  expect(isSelf(LEGACY_MODULE_ID)).toBe(true)
  expect(isSelf(MODULE_ID)).toBe(true)
  expect(isSelf("prefrontal-core-other")).toBe(false)
  expect(source).toContain('crate::module_name!("cortexkit/", "")')
  expect(DATA_DIRECTORY).toBe(`cortexkit/${rustModule}`)
  expect(prefrontalDataDirectory("/home/example")).toBe("/home/example/.local/share/cortexkit/prefrontal")
})
