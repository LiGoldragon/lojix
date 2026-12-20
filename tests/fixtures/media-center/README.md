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
paths can differ in a new capture. The fixtures have distinct socket addresses and modes, distinct configured
magnitude and hardware pairs, and two different strings in the two
`Option<String>` job positions. The 0.26.20 configured node is Resident.
The 0.28.3 configured cluster node is ByHand and its generic node is AtBoot.
The tests compare both whole carried rows with independently authored
expectations and resume each job to a controlled eval stop. The [18] case
retains the actual 0.26.20 job bytes in the 0.28.3 evidence family.

    ef9edd0dd652fc81e91a4d94afdc56a0384afeb19e2fcfc24cdcb5c0e5473207  02620.matrix
    e31458f7e7a1369fdf6f5a6f03f865dbeaa492e92f5084fd1128d71b1a1a7ea0  02620.json
    12b864444b7de408a3f250ae23c86344858758c0633bcc2bdea16e268019aba7  0283.matrix
    3cb4fb902aeb6d9ddb60398726944640c5d1e78484238fe5bf816d4cf0c08196  0283.json
