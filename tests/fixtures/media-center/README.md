# Exact Lojix predecessor stores for media-center 0.7

These disposable, synthetic stores were produced by their named writers'
own typed admission path. No target was contacted. Both hold an admitted
host job, its correlation history, and desired configuration closed to the
ordinary authority. The accompanying JSON was made by each writer's pinned
projector from the job's own proposal; the two spellings intentionally differ.

| Fixture | Writer | Horizon | Admission |
| --- | --- | --- | --- |
| `02620.matrix` and `02620.json` | `b432377d5ce462fca5c00cef390536ed9b4a84e8` | `983976d40728089e809966a659a8ea37f166dabd` | (4,4) |
| `0283.matrix` and `0283.json` | `4ba657a4fb837db40c1c09529561b37422fca0d2` | `df4e4f5dec492496e901cd2c802f21878807a553` | (5,5) |

To reproduce, use a scratch copy of the named writer, place the corresponding
`capture_*.rs` in its `tests/` directory, and run its locked development
shell on the builder with `CAPTURE_STORE` set to a fresh temporary directory:

    nix develop -c cargo test --locked --test capture_02620
    nix develop -c cargo test --locked --test capture_0283

Do not run both commands against one copy or one output directory. Fixture
hashes identify these exact binary stores; redb metadata and build environment
paths can differ in a new capture. The candidate tests read inventories,
bind each claim to its exact bytes, test refused and partial decisions, and
reopen and resume a private carried store to the evaluation boundary.

    3de71d23a98362eb9d917d6d8f881c6b436773a3bfbc44fc7bdfe636770776d1  02620.matrix
    e31458f7e7a1369fdf6f5a6f03f865dbeaa492e92f5084fd1128d71b1a1a7ea0  02620.json
    c9094a2cc713cddf7edcb6c8aedc4a9211bd6e57d3d82b024a090d11c2b89f46  0283.matrix
    3cb4fb902aeb6d9ddb60398726944640c5d1e78484238fe5bf816d4cf0c08196  0283.json
