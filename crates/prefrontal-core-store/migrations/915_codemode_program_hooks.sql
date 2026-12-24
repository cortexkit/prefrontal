-- What the open answer of a code program says about the hooks that check its
-- tool calls, and which tools it was refused because of them. It is decided
-- once, when the program starts, and is empty for a program without such hooks.
ALTER TABLE codemode_run_scope ADD COLUMN program_hooks_json TEXT
  CHECK (program_hooks_json IS NULL OR json_valid(program_hooks_json));
