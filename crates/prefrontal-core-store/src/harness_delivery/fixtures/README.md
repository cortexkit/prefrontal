# Harness callback fixtures

The callback examples use synthetic requests and receipts in the Thalamus
harness wire format. The core store uses them to exercise its mirrored decoder
and to check how callbacks update delivery state.

The basic fixtures cover both native and emulated landing evidence. Initial
terminal callbacks use sequence 1 and `resolution: false`; the host-history
resolution uses sequence 2 and `resolution: true`. The request uses a 60,000 ms
hold limit.

`landed_native_with_host_metadata.json` adds optional host metadata to a native
landing. The host-history evidence and the metadata name the same message.
Tests check that the metadata changes callback identity without changing request
identity or delivery settlement.
