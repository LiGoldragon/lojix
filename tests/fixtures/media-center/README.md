# Exact Lojix predecessor stores for media-center 0.7

These disposable, synthetic stores were produced by their named writers'
own typed admission path. No target was contacted. Each holds an admitted
host job, its correlation history, and desired configuration closed to the
ordinary authority. The accompanying JSON was made by each writer's pinned
projector from the job's own proposal; the projected shapes follow the writers.

| Fixture | Writer | Horizon | Admission |
| --- | --- | --- | --- |
| `02620.matrix` and `02620.json` | `b432377d5ce462fca5c00cef390536ed9b4a84e8` | `983976d40728089e809966a659a8ea37f166dabd` | (5,5) |
| `0283.matrix` and `0283.json` | `4ba657a4fb837db40c1c09529561b37422fca0d2` | `df4e4f5dec492496e901cd2c802f21878807a553` | (6,6) |
| `02623.matrix` and `02623.json` | `6efc9671` | Horizon 0.23.3, `983976d4` | (5,5) |
| `02912.matrix` and `02912.json` | `5ea36ca` | Horizon 0.25.2, `f69060af` | (6,6) |
| `0301.matrix` and `0301.json` | `bb5362f` | Horizon 0.26.0, `d648879` | (6,6) |

To reproduce, use a scratch copy of the named writer, place the corresponding
`capture_*.rs` in its `tests/` directory, and run its locked development
shell on the builder with `CAPTURE_STORE` set to a fresh temporary directory:

    nix develop -c cargo test --locked --test capture_02620
    nix develop -c cargo test --locked --test capture_0283
    nix develop -c cargo test --locked --test capture_02623
    nix develop -c cargo test --locked --test capture_02912
    nix develop -c cargo test --locked --test capture_0301

Use a separate copy and output directory for each capture. Fixture
hashes identify these exact binary stores; redb metadata and build environment
paths can differ in a new capture. The fixtures have distinct socket
addresses and modes, and distinct configured magnitude and hardware pairs.
Each writer admits deployment 1 as generation 41, following an observed
generation 40. The synthetic cursor also has four distinct
nonempty optional text fields: closure path, resolved flake reference,
revision, and boot-once unit. The 0.26.20 configured node is Resident.
The 0.28.3 configured cluster node is ByHand and its generic node is AtBoot.
The tests compare both whole carried rows with independently authored
expectations and resume each job to a controlled eval stop. The [18] case
retains the actual 0.26.20 job bytes in the 0.28.3 evidence family.
The 0.26.23, 0.29.12 and 0.30.1 witnesses store a user in the job and desired
configuration. The two main writers also store a catalog HomeRoot. The 0.30.1
writer gives its user two ordered microphone setters; neither the user nor
the cluster gets any invented new value during carry. No fixture uses private
production data.

    25ef3e2b5b81f71fb5a03fd1b73cdf9ef1da83e03d9758b8cb34efe0a0c562e6  02620.matrix
    e31458f7e7a1369fdf6f5a6f03f865dbeaa492e92f5084fd1128d71b1a1a7ea0  02620.json
    242175fcfd61b362c707d143c711d72884d7dd24a93bd5ee696ed8b77db77efe  0283.matrix
    3cb4fb902aeb6d9ddb60398726944640c5d1e78484238fe5bf816d4cf0c08196  0283.json
