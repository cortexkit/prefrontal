# Restart-drain send replies

These are complete response bodies from the module connection in the synthetic
`a_queued_send_reports_its_restart_wait_until_its_run_starts` test. The test
uses a temporary store and a scripted model. `before/` is the unfixed build;
`after/` includes the durable restart wait.

Each simulated process restart drops the old registry and connection, reopens
the same durable store, and serves requests from a new registry and connection.

- `drain-send.json` and `drain-send-status.json`: a send is stored on an idle
  session while another session keeps the accepting drain open.
- `recovered-send.json` and `recovered-send-status.json`: after reopening the
  store in a replacement process held in its own accepting drain. The send is
  still pending because that drain prevents queue recovery from starting it.
  The new process reports the first drain's timestamps, not its own.
- `started-send.json` and `started-send-status.json`: an identical keyed send
  and status poll after the next restart durably starts the run, with the
  model held open so both replies show `active`.

Each JSON file is the captured body with a final newline added. `SHA256SUMS`
covers the twelve JSON files.
