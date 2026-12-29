# A program rejects the chosen effort level

Synthetic answers of Third-Party Harnesses (commit `4c53f2e13c`), an unchanged copy of its
`thalamus-effort-unavailable-v1/effort.json`. In `confirmed`, the ended turn names the program, the
effort, the model and the provider in the cause `effort_unavailable`. In `missing`, the program gave no
such reason, so none may be guessed from the chosen effort. Whether the turn had started is unknown in
both, so the message is never sent again by itself.
