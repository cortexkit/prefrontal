# Core-owned routing fixtures

These frozen inputs keep core's wire-consumer tests independent of the routing
implementation. The model facts, route replays and catalog replies exercise the
Striatum wire contract with local fixture files.

`catalog-seed.json` and `serialized-fragments.json` were already core-owned.
The latter retains its historical source label so its recorded bytes do not change.
