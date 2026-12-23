# Entorhinal hub samples

`where-hub.json` pins two valid `agent.where` residence claims.

Both recorded claims are `held_elsewhere`: one has a hub box ID and the other
has an `engram:` holder from before the switch to the hub. The reader tests pass
the original `agent.where` reply bytes through unchanged. For batch and watch
coverage, they wrap the same claim fields in the corresponding wire envelopes.
In all three paths they also test a local variant that changes only the box
claim's status to `held_here`; that variant is not a recorded reply.
