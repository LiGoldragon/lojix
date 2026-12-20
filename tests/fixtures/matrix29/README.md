# Exact Matrix 29 predecessor

`0299.matrix` was captured from Lojix `main` 0.29.9 at
`3f2c4dfa60e953d1b3e6294284ed7183214a6454`. The fixture writer is
`capture.rs`: run it as `tests/capture_matrix29.rs` with that checkout's
locked toolchain and dependencies, with `CAPTURE_STORE` a new absolute file.
No daemon, target or deployment effects run in the capture. The write uses
the predecessor's actual admission and cursor APIs.

The file has a desired configuration, explicit nonempty SystemdRun and Bash
paths and a retained CompleteHost ActivateNow job in Activating. Matrix
29 identifies its deploy-job and nexus-configuration families by `[27; 32]`
and `[28; 32]`. The 0.31 reader adds separate families; the old job must still
read as `ActivateGeneration`, not as a job requiring a Home roster.

Fixture SHA-256: `1d118439377eb7bc8bc3734415d3a7478b1f8683923e1e71c08a000c8cd9b211`.
