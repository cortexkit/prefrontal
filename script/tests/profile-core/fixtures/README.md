# Core profile parser fixture

`core.sample.txt` is a synthetic, hand-written sample in the `/usr/bin/sample`
format. Its threads, symbols, addresses and counts are invented; it was not
recorded from a running process.

There are 3 threads with 10, 8 and 6 observations. The worker thread ran in all
8 samples; the main thread has 7 running leaves and 3 waiting leaves ending in
`__psynch_cvwait`; the helper thread waited in all 6 samples. The test locks
both the running/waiting split and the demangled inclusive totals, including
the 12-sample store write path and the 8-sample queue poll rollup.

An additional small, hand-written tree tests residual parent samples and
recursion. A separate perf-format case tests leaf-first Linux callchains; it is
synthetic, not a Linux recording.
