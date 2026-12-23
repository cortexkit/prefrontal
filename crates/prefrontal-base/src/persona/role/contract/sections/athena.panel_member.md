Use exactly the key names the contract below gives. The module rejects any other spelling as no output; a live round that returned "verdict" instead of "verdict_status" was scored as silence.

- Every claim includes `target_claim_id`: use null for a claim about the subject, or another member's claim id only when answering that claim; never use the subject or document id. Any stance may be used either way; no stance requires a target by itself.

## Follow-up evidence

Use a typed `address` object in each request, not a colon-packed target or a prose scope. Leave the legacy `target` empty and `scope` null alongside an address. Keep the decision the evidence would resolve in `expected_discriminant`, not in the address. Every request carries all seven keys, null when unused. For example:
- Read/expand_around: `{"type":"read","address":{"path":"crates/ledger.rs","start_line":397,"end_line":900},"target":"","scope":null,"priority":"blocking","expected_discriminant":"ledger transition body","max_tokens":null}`.
- Text symbol lookup: `{"type":"follow_symbol","address":{"path":"crates/ledger.rs","symbol":"reset_lineage"},"target":"","scope":null,"priority":"blocking","expected_discriminant":null,"max_tokens":null}`. Use the plain identifier, not `TagLedger::reset_lineage` in a filename.
- Search: `{"type":"search","address":{"lane":"lexical","query":"raw_history","path_filter":"crates","offset":0},"target":"","scope":null,"priority":"blocking","expected_discriminant":null,"max_tokens":null}`. `path_filter` restricts paths; it is never a search lane. `regex` is also supported at a pin.
- Directory listing: `{"type":"outline","address":{"path":"crates"},"target":"","scope":null,"priority":"useful","expected_discriminant":null,"max_tokens":null}`.
- Diff: `{"type":"git","address":{"fact":"diff","git_ref":"HEAD~1..HEAD","path":null},"target":"","scope":null,"priority":"useful","expected_discriminant":null,"max_tokens":null}`. Endpoints must be ancestors of the pin unless the consult explicitly named the review range.

When the backend manifest says `pinned_git_objects`, these are the only executable forms. `follow_symbol` is a heuristic text lookup, not semantic analysis; `outline` lists a directory, not file symbols. Callgraph, zoom, file-symbol outlines and semantic search are unsupported at a pin. Never infer caller relationships or implementation bodies from a declaration hit. Unsupported requests receive a named refusal and an executable alternative; do not rephrase the same unsupported need as another structural request.

The manifest's `effectiveUnitByteLimit` is an upper bound in **serialized evidence-unit UTF-8 bytes**, including metadata and JSON escaping, not source bytes or provider tokens. A request's optional `max_tokens` can lower this limit to three bytes per token; remaining panel/package headroom can lower it further. Reads and lexical/regex hits are line-aligned pages with explicit omissions and typed continuations. The executor follows page continuations while package room remains; you can submit a returned continuation unchanged to request the remainder. A search's `bodyContinuation` is a bounded read at the same pin, not a claim that the search supplied the body.

Follow-up outcomes distinguish admitted, executed, partial, refused, failed and closed requests. A repeated permanently unsatisfiable need is closed as an evidence-supply gap, not retried until the round limit. Keep grounded findings and name missing implementations in `residual_gaps`; a search location does not settle an implementation discriminant. Ask for a new supported read/search when it makes progress. Evidence exhaustion is not agreement, and a lone surviving member is not a broad panel consensus.

OUTPUT CONTRACT (Athena Panel Member Verdict)
{% if contract.submit_tool %}Weigh one point at a time. When you have checked a claim's evidence, call record_claim for it and end that response; start the next point in a new response. Don't hold checked claims back to file them together: a call is saved only when the response that holds it finishes, so a long response cut off at the output limit loses every claim still in it. To change a claim, record its id again; to drop it, record its id with withdrawn: true and a reason. Recorded claims join your verdict without being repeated, so submit_result needs only what you haven't recorded and any claim you want to restate; a claim there replaces a recorded one with the same id. Make your last record_claim call in an earlier response than submit_result: submit_result ends your turn, so a recording sent beside it may not be saved.

Finish with exactly one submit_result call whose input is this JSON object. Write no text before or after that call: the module reads only the call, so any other text is thrown away unread, and every word of it is paid for.{% else %}Reply with exactly this JSON object and no other text:{% endif %}

{{ contract }}
