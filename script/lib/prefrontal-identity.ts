import { join } from "node:path"

// Rust owns the identity; the parity test keeps operator scripts in step without
// making them read Rust source while they run.
export const MODULE_ID = "prefrontal"
export const LEGACY_MODULE_ID = "prefrontal-core"
export const DATA_DIRECTORY = `cortexkit/${MODULE_ID}`

export function isSelf(moduleId: string): boolean {
  return moduleId === MODULE_ID || moduleId === LEGACY_MODULE_ID
}

export function prefrontalDataDirectory(home: string): string {
  return join(home, ".local/share", DATA_DIRECTORY)
}
