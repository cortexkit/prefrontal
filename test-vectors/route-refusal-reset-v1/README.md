# Refusals that say when a model has quota again

Recorded from routing's real `route.select` handler on commit 68108472 (22 Dec 2026), then only
indented. Names and times are invented; "now" is 1800000000000.

- `detail.reset_at_ms`: when to ask again. At most 15 minutes ahead for quota causes.
- `detail.blockingCauses[].adequateRoutes[].resetAtMs`: when the model really has room again. A JSON
  number that may be written with a decimal point (1800001800000.0), as this field always was.

- `reserve-known-reset.json`: Two accounts are full, one is above its keep-free share. resetAtMs is the first real reset; reset_at_ms is the retry hint, 15 minutes ahead.
- `reserve-unknown-reset.json`: The same, but no reset time is known: both times are left out.
- `earliest-account-cannot-serve.json`: The account that resets first can't serve this model, so the next one counts. It has two full windows; the later reset counts.
- `switched-off-no-time.json`: The good enough model is switched off in the settings: no time.
- `short-pause-only.json`: One account is full for two days, the other pauses for 20 seconds: the hint is the 20 seconds.
- `short-pause-all-inadequate.json`: The same with a weaker model in the request.
