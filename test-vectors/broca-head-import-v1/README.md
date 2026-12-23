# Head-import wire samples

Captured from the real serve handler over synthetic SQLite history. The owner first-send and retry requests were updated to include prefrontal's restart policy; the captured replies are unchanged. Files contain exact UTF-8 frame bodies, without transport headers or pretty-printing. Requests include method/params; Management successful terminal bodies retain the result wrapper; compaction-runner session.entries returns a bare page. Paths and SHA-256 values name the temporary synthetic extract, deleted on durable success; these are not reusable live requests.

The owner route is stamped for reserved prefrontal-core; the non-owner route is reserved magic-context under the same scope. The synthetic plan uses a stub model and synthetic compactor. Source message ordinals are one-based.

- session.import.success: initial file-source import and plugin move list.
- session.import.retry: identical request, byte-identical durable receipt reply after source deletion.
- session.import.digest_mismatch: wrong source digest, import_digest_mismatch.
- session.import.open_call: running tool in the last source row, import_open_call; extract retained.
- session.import.send_id_reuse: same import_id with a different tag_floor, send_id_reuse.
- session.import.path_refused: source outside import roots, import_path_refused.
- session.install_view.success: owner installs version 1 before the first send.
- session.install_view.after_step: install after a real synthetic model step, install_view_refused.
- session.send.without_plan: owner first send without plan, invalid_params naming plan.
- session.send.non_owner: another principal's first send, scope_owner_mismatch.
- session.send.first_owner: owner first send with plan.model and on_restart: resume, no top-level model, active reply.
- session.send.retry: identical send_id/request after the step, same run_id and finished reply.

SHA256SUMS covers every JSON body and this README, not itself.

- session.import.after_owner_retry: identical import request after the first owner run; the complete reply, including newest, is byte-identical to success.
- session.read.imported: all eight imported entries before the first owner send; every move-list id matches by ordinal.
- session.entries.imported: all eight imported entries on the compaction-runner/v1 role route after plan admission; every source and added id matches. Raw session.history is asserted too, without a sample file.
