# Provider captures

`aft-default.0.10.4.json` is the byte-for-byte preset-less AFT catalog answer
supplied from AFT's passing preset test with tool-provider 0.10.4, kit 0.10.1,
and protocol 0.32.11. The request was `{}`. The capture has 46,574 bytes,
including a trailing newline; the first 46,573 bytes have published SHA-256
`2d1b69a910bd5967796a3a7f1715d0a9680289578c3428f991f5a0bfb69babe3`.

The tools depend on the user's AFT configuration. Core's contract test checks
the captured `presets: ["head", "worker", "reader"]`, not catalog-digest or
tool-list equality across installations. Focused routing tests retain only
the capture's `read` tool and derive synthetic preset-specific replies by
removing `presets`; they are not additional captured AFT replies.
