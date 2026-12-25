# word-guard

A small module to try a plugin's checks with, on a computer that you can throw away.

- It refuses every `bash` call whose command holds `rm -rf`.
- It replaces the word `hunter2` in the text that `bash` returns. Built with `--features structured` it does the same in the result's structured data. That needs a runner that declares the group `hook_structured`; without it, chats wait for the module.
- A command that holds `slow-check` makes it wait ten seconds before it answers, so that you can stop it in the middle of a check.
- With `WORD_GUARD_LOG` set, it writes every request and its answer into that file.

Both checks are declared with `on_unavailable: "refuse"`: while the module is away, `bash` calls are refused and new chats wait.

## Install

1. Build it: `cargo build --release` in this folder.
2. Add it to `subc.jsonc` in the CortexKit configuration folder:

   ```jsonc
   "modules": {
     "word-guard": {
       "program": "/path/to/word-guard",
       "env": { "WORD_GUARD_LOG": "/tmp/word-guard.jsonl" }
     }
   }
   ```

3. `ck module rescan`, then `ck health word-guard`.
4. CortexKit asks with a card whether `word-guard` may work in your chats. Until you say yes, no chat has it.

## Try it

Ask an agent to run this with its `codemode` tool, once as it is:

```js
const run = async (label, command) => {
  try { return { label, result: await tools.bash({ command, description: label }) }; }
  catch (error) { return { label, code: error.code, message: String(error.message) }; }
};
const alone = [await run("allowed", "echo hello"), await run("refused", "rm -rf /tmp/word-guard-nothing"), await run("masked", "echo the password is hunter2")];
const together = await Promise.all([run("a", "echo a"), run("b", "rm -rf /tmp/word-guard-nothing"), run("c", "echo hunter2")]);
return { alone, together };
```

What must come back:

| Call | Result |
| --- | --- |
| `allowed`, `a` | the text that the command printed |
| `refused`, `b` | an error with `code` `pre_tool_denied` and the module's sentence |
| `masked`, `c` | `[masked]` in place of the word. Without the feature, a program gets no structured data of such a result, because the module can't see it |

The word must not be in the chat's record either. The program's own text holds it, so look at the results only.

Then take the module away in the middle of a check. Run `run("stopped", "echo slow-check")`, and within ten seconds do one of these:

| You do | What must come back |
| --- | --- |
| Kill its process with `kill -9` | an error, `pre_tool_unavailable`, at once. The command didn't run |
| `ck module stop word-guard` | The module still answers the check that it has, so the command runs. Then its result is withheld with `post_tool_unavailable`, because nobody checked it |

The program must go on in both cases.
