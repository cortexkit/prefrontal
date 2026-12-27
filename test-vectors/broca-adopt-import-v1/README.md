# A first plan on an imported chat

Linux service test `head_import_serve::sealed_move::adopt_import::adoption_replies_and_capability`, tree `071db5f87ae8040980ec0852ef2dfd195e0b6878`, runner contract 0.10.86. Each file is a request body, response body or error body. The route and session identity are not in the request. This is a synthetic four-message import, not a customer's chat.

00 declares `adopt_import`, `adopt` and `plans`. 01 is the wrong owner. 02 is the right owner with the wrong model. 03 applies the plan and returns the last imported ordinal, 4. 04 repeats it after reopening the chat and returns the same bytes. 05 changes the plan under another id and gets `plan_drift`, naming the applied digest. No model request ran in this sequence.

The test deliberately reuses `open` after the two refusals to detect a leftover reservation. A caller changing the plan after a refusal should use a new `send_id`.
