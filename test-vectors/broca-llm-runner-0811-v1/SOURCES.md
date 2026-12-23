# Sources and boundaries

The 77 JSON bodies are copied verbatim from Broca's serve-path captures for
llm-runner 0.8.11. No IDs, timestamps, cursor digests, formatting, or message
content are normalized. `SHA256SUMS` lists every body, and the integrity test
pins that manifest.

The README is the file map:

- `before/` and `before-denied/`: original 0.8.7 serve captures (28 bodies).
- `after/` and `after-denied/`: corrected writer serve captures (29 bodies).
- `core-before/`: the first 0.8.11 implementation, before the serving correction,
  **not** the 0.8.7 implementation; `core-after/`: the corrected writer.
  These 18 bodies add sends, completed run status/result, two linked read pages,
  and real subscribe refusal ERROR bodies.
- `model/`: two model-input pins, **not** Broca reply bodies. Core checks their
  file integrity but does not pretend they are application-response decoders.
