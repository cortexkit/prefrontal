# AFT versioned tool catalog samples

These are the exact UTF-8 `tool.catalog` response bodies (no framing or trailing
newline) from AFT commit `9c35daac9e383d64840f11f226a0fbd3d8ff4d3a`. All tools
advertise version `1.0.0`. The capture used default head settings and no remote
runs or PowerShell.

| File | Exact request body | Tools |
| --- | --- | ---: |
| `head.catalog.json` | `{"preset":"head","params":{"model":{"provider":"example","model":"claude-opus-5-5"}}}` | 22 |
| `head-gpt.catalog.json` | `{"preset":"head","params":{"model":{"provider":"example","model":"gpt-5.5"}}}` | 21 |
| `reader.catalog.json` | `{"preset":"reader","params":{"model":{"provider":"example","model":"claude-opus-5-5"}}}` | 8 |

The GPT head advertises `apply_patch` in place of `edit` and `write`. The two
model hints produced identical reader reply bytes. `SHA256SUMS` covers the three
JSON bodies.
