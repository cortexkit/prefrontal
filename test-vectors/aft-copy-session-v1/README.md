# AFT `agent_data.copy_session` vectors

These are unmodified request/reply pairs from AFT's `copy_session_wire_vectors`
handler test. Prefrontal uses them to check the management request body and
the decoding of successful replies and daemon error frames. The caller is
daemon-stamped `reserved:prefrontal` except in `not-allowed.json`.
