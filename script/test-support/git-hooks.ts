/**
 * Agent shells can inject `core.hooksPath` through GIT_CONFIG_COUNT,
 * GIT_CONFIG_KEY_<n> and GIT_CONFIG_VALUE_<n>, so every commit or checkout in a
 * fixture repository runs the operator's hooks. They cost seconds per commit and
 * are not what any test checks. Test files that build Git fixtures call this
 * once at load time; child git processes inherit the cleaned environment. Every
 * other injected setting is kept, renumbered.
 */
export function dropInjectedGitHooks(env: NodeJS.ProcessEnv = process.env): void {
  const count = Number(env.GIT_CONFIG_COUNT ?? 0)
  if (!Number.isInteger(count) || count <= 0) return
  const kept: Array<[string, string]> = []
  for (let index = 0; index < count; index++) {
    const key = env[`GIT_CONFIG_KEY_${index}`]
    const value = env[`GIT_CONFIG_VALUE_${index}`]
    delete env[`GIT_CONFIG_KEY_${index}`]
    delete env[`GIT_CONFIG_VALUE_${index}`]
    if (key === undefined || key.toLowerCase() === "core.hookspath") continue
    kept.push([key, value ?? ""])
  }
  kept.forEach(([key, value], index) => {
    env[`GIT_CONFIG_KEY_${index}`] = key
    env[`GIT_CONFIG_VALUE_${index}`] = value
  })
  if (kept.length > 0) env.GIT_CONFIG_COUNT = String(kept.length)
  else delete env.GIT_CONFIG_COUNT
}
