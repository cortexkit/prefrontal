# Public fixture subset

`SHA256SUMS` is the producer's manifest, except for the README's own entry. These
entries name logs that are not part of the public tree:

- `owner-after.log`
- `owner-green.log`
- `owner-red.log`
- `upload-red.log`

The integrity test verifies every other file against its manifest entry and
rejects the presence of a withheld log.
