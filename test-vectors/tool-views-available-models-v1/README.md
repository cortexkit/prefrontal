# `available_models` tool replies

These are the program tool's `tool-result/v1` envelopes. Each sample records the
arguments, the simulated Routing answer (if the Routing build serves the group),
and the reply Prefrontal returns. The models and cursor are fixture values, not
claims about a live catalog.

`available_models_program_gets_routing_rows_and_pins` reads these through the
program tool route. `matches.json` includes a blocked model, a shared Routing
cause, and an unknown row member. `second-page.json` exercises an opaque cursor
and an unknown billing value. `routing-without-group.json` has no Routing
answer because only `role.describe` is sent.
