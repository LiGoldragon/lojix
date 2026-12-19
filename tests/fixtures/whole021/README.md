# Six Lojix 0.27.1 row payloads

These are complete archived record *values*, not raw inner Horizon bytes,
record keys, catalog entries, an entire redb database, or evidence about
how many production rows there are. A capture-only Rust test was appended
to the disposable checkout's `src/lib.rs` to reach the original private
`NexusConfigurationRecord { state: nexus::ConfigurationState<_> }`.
The source's unmodified `runtime_model::DeployJob` supplied the other root.
The fixture opens no store and runs no deployment, job or subprocess.

## Which writer

* Lojix **0.27.1, 3fa6ca28864f33ad1ffbd9c10d197bdffcef362b**, published
  `query-pairing-a7bcd0`. `git archive` supplied the sources and Cargo.lock.
* Horizon **0.23.1, 86bbd2134d5551308582b80f21e2159e8c7e3f01**;
  ordinary signal-lojix **a81decfd0ec1d6d82766f085cd5b5bdd5ea09d27**;
  meta-signal-lojix **4d229e498ce7819d6b1fb0f43b81368961aaf652**;
  nexus **a84bfa960c0d5c02d30048c4bbbc67dfef79a67c**;
  Matrix **5cae50a1ac58df32f19d6a9c846735ddef72321a**.
* rkyv 0.8.18, little-endian unaligned 32-bit pointers. The capture
  serialized each actual root with `rkyv::to_bytes`; all six decode back to
  the exact original typed values with `rkyv::from_bytes`. Two independent
  invocations produced byte-for-byte identical files. The archived values are listed in `SHA256SUMS`.
* The nonempty Horizon is reconstructed by the **old** library itself from
  `writer.rkyv`, SHA256 b6ac61e1d6305501eb929e5afbba0a7e5653f2e2ca560a388e2ceb51c9be0912;
  the canonical target expectation is `expected.datom`. A node with Some.Undefined
  motherboard, user and node capabilities, finite decimals and synchronization
  ensures that this is not an empty compatibility-only sample.

## Expected semantics

From `src/lib.rs` at the writer: table `deploy-job`, family `DeployJobFamily`,
hash `[5;32]`, keys decimal deployment IDs; table `nexus-configuration`,
family `NexusConfigurationFamily`, hash `[12;32]`, key `desired` for each of
the three independent variants. Those old schema hashes are reused; matching
one of them alone does **not** identify a particular production writer.

| File in this directory | Key | Bytes | Expected after a typed conversion |
|---|---|---:|---|
| deploy-host.rkyv | 701 | 1391 | Some Host(CompleteHost/Evaluate); explicit typed Horizon; no secrets |
| deploy-home.rkyv | 702 | 1399 | Some UserEnvironment(li/Realize); explicit typed Horizon; secrets-directory reference |
| deploy-no-submission.rkyv | 703 | 610 | None: do not invent a submission or a Horizon |
| configuration-no-defaults.rkyv | desired | 264 | NoTestDefaults, ordinary Configure closed |
| configuration-defaults-no-horizon.rkyv | desired | 327 | Hermetic TestDefaults, Horizon None; ordinary Configure closed |
| configuration-defaults-horizon.rkyv | desired | 921 | Hermetic TestDefaults with the actualized Horizon; ordinary Configure closed |

Each job has generation ID = its key + 1000, cursor `Built/CopyClosure`,
phase receipt event position = key + 2000 and state marker = (key + 3000,
key + 4000). Check both marker fields and the entire saved cursor, override
vector, resolved ref and optional values against `capture.rs`. For all three
configurations verify `meta_configure_occurred=true`, both socket paths and
modes (0640 / 0600), state directory, daemon hostname, and the exact defaults
choice. Do not turn a missing nested value into NoTestDefaults or reopen the
ordinary gate. An unproven writer must still be reported/preserved, even if
its bytes happen to decode under this reader.

## Reproduce on Prometheus (no writer checkout is modified)

In a new scratch directory containing this material:

    mkdir src out
    git -C ~/Code/lojix archive 3fa6ca28864f33ad1ffbd9c10d197bdffcef362b | tar -C src -xf -
    cat capture.rs >> src/src/lib.rs
    cp writer.rkyv src/src/whole021-horizon.rkyv
    export CAPTURE_DIRECTORY="$PWD/out" CARGO_TARGET_DIR="$PWD/target"
    (cd src && nice -n 19 nix shell -j 4 --cores 4 github:LiGoldragon/build-base/4c0fca6e41e478eff827784d227dba87a9bab781#toolchain -c cargo test --locked -j 4 -p lojix --lib capture_predecessor_rows::publish_six_archives_without_opening_a_store -- --exact)
    (cd out && sha256sum -c ../SHA256SUMS)

`capture.rs` is the full appended test source. No other implementation or
dependency was changed. The six archived files, not the capture helper itself,
are the independent byte witnesses.
