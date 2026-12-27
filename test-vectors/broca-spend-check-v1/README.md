# Work that waits because spending limits can't be checked

Recorded by Model Runner's serving code from invented stored states, before its release.

- `queued.*`: the message waits for the check in the queue, with the runner's 60-second deadline.
- `paused.*`: a run waits between two steps, for as long as it takes. `bounded.*`: the same with a
  deadline.
- `unstarted.*`: the deadline passed before the run began. The send is `not_delivered`, so the
  same words can be sent again.
- `started.*`: the deadline passed after a step. The send stays delivered, and only the run ended.
