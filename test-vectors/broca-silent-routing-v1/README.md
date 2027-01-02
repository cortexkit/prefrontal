# A send that is refused because AI Model Routing didn't answer

Model Runner, private branch `private/refusal-word-0310`, for a version after 0.4.309. The files are the exact bytes of the error body of `session.send`, written by Model Runner's own code
(its golden files). `before/` is what every public version answers, `after/` what it will answer.

* The code changes from `routing_unavailable` to `account_selection_refused`, as the runner contract (§12.1) says.
* `detail.routing_code` is `account_selection_unavailable`. `detail.reason` says what happened: `unreachable`, `no_decision_within_budget` or `invalid_pick`.
* `detail.retry_after_s` and `detail.retry_after_secs` say when to ask again: 5 seconds.
* The class stays `transient`, and nothing was written: the same send can be repeated.
* A message that waited in a queue ends with the same code as `error.provider_code`, with `retry_after_secs: 5.0` and the same `detail.reason`.

Please read them with your reader and say pass or fail.
