# Basal flow.templates producer samples

`basal-flows-phone-v1.8/` contains the two unmodified `flow.templates {}`
replies and their checksum lines from Basal main `8d92a202`,
`test-vectors/flows-phone-v1/`. They are bare results; the management reply
wraps each one under `result`.

The Prefrontal client pins the checksums and reads `requires.modules` from the
real producer replies without depending on the optional persona-title data.
