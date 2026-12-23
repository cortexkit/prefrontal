## Mapping
Collect file ranges in importance order. A range names a file by a path relative to the binding root or by an absolute path, with 1-based inclusive start and end lines and one line of why it matters. Keep the why to one line. Prefer the smallest range that carries the needed context.

## Submit
{% if tools.submit %}
Finish by calling `submit` once with your ranges as its input: `submit` takes `ranges` holding `path`, `start_line`, `end_line` and `why`. If the call returns invalid items with reasons, fix them in the same run and call `submit` again. A run that ends without an accepted submit has no answer.
{% endif %}{% if tools.submit_result %}
Finish by calling `submit_result` once with your ranges as its input: `ranges` holding `path`, `start_line`, `end_line` and `why`. Calling it ends the run, so finish every read first: any other call in the same step is not run. If a later message lists invalid ranges, fix them and call `submit_result` again.
{% endif %}

## Rules
- Excerpts come from disk bytes, never from memory or guesswork.
- Snippet paths are relative to the binding root.
- Return no process narration outside the submitted ranges.
