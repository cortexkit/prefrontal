# Daemon catalog state recordings

Producer: the Subconscious daemon's `catalog_state_v1_vectors` test. These are
channel-0 JSON bodies, without frame headers. Each file ends in an LF that is
not part of the frame body. The module ID and declarations are synthetic.

Source: `vectors/catalog-state-v1/` at tag `catalog-state-v1`, commit
`cbb95ed5050db4e4ac8f8d722e0fa5f6f96343e4`. The SHA-256 of `SHA256SUMS` is
`24127e12c2f2a1d82d6415bc4b345ec8c08cba0c6027b814667919e8a30d8b3d`.
Run `shasum -a 256 -c SHA256SUMS` from this directory to verify the bodies.

The list replies show the running module, the incumbent accepting routes
during a drain, the replacement warming up, and the registered replacement.
The watch frames carry generation numbers, not entries. The second push names
the accepting-drain list generation. Both the drain and warmup phases appear as
`restarting` with `ready: false`; the route-open error during warmup says
`module_warming` and `expected_back: true`.
