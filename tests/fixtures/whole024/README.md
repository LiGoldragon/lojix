# Nine whole Lojix 0.28 archives

The released writer was Lojix 0.28.0 at `ea66740a871bbc89755e02b0888eac9553f3352d`.
A capture-only test appended to its archived source (capture.rs) serialized the
actual job and desired-configuration types using the released Cargo.lock.
Both independent runs produced the SHA-256 values in SHA256SUMS. No running
host or production file supplied data. The same writer asserted the jobs,
mutated the singleton configuration and verified its raw stored bytes in four
private Matrix files. Each family registration matched the released descriptor.

Five job payloads: 701 host with Horizon, 702 Home with Horizon, 703 no
submission, 704 host without Horizon, 705 Home without Horizon. Four payloads
for the singleton desired configuration: no defaults, defaults without Horizon,
and defaults with Horizon under each value of meta_configure_occurred. The
nonempty definition has all four 0.28 user capabilities and a carried, added
persona word. Four payloads need a chosen library; the other five do not.

prior.datom is the released writer's input. chosen.datom and target.datom
are independent successor fixtures, never read by the released writer.

`deploy-host-unknown-peer.rkyv` is a separate negative from the same released
writer (SHA-256 `08d3f28a5b4310144975a2d5adaf2274ec47f22f2a3abd14390dfbfcdc1f5fc5`).
Its source differs from `prior.datom` only by the synchronization
`[ { atlas forge home } ]` instead of an empty list. The archive decodes,
but the cluster does not contain forge. Interpretation must identify the
row and refuse it, not repair the definition or publish a receipt.

The checked-in `configuration-defaults-horizon.matrix` is the stopped file
with five engine-logged jobs and closed ordinary configuration authority
(sequence 9; SHA-256
`391007158d060b5d85940c790895a7c99136da100f9f264e7bc243ac1b9d4be8`).
It exercises fault and versioned-log rebuild, not just raw row decoding.

## Reproducing the capture

On the builder, set `FIXTURES` to the absolute path of this fixture directory
and `LOJIX` to a checkout containing the published 0.28.0 commit. Use a
fresh temporary directory; neither witness opens a deployed store. The
inputs go in the extracted writer's **src/** directory, not in its tests.

```sh
D=$(mktemp -d)
mkdir "$D/writer" "$D/rows" "$D/stores"
git -C "$LOJIX" archive ea66740a871bbc89755e02b0888eac9553f3352d |
  tar -x -C "$D/writer"
cd "$D/writer"
cp "$FIXTURES/prior.datom" src/prior.datom
cat "$FIXTURES/capture.rs" "$FIXTURES/store.rs" >> src/lib.rs
export CARGO_TARGET_DIR="$D/target" RUST_TEST_THREADS=4
export CAPTURE_DIRECTORY="$D/rows" ROW_DIRECTORY="$D/rows" STORE_DIRECTORY="$D/stores"
BASE=$(jq -r '.nodes[.nodes.root.inputs.base].locked.rev' flake.lock)
nice -n 19 nix shell -j4 --cores 4 "github:LiGoldragon/build-base/$BASE#toolchain" \
  -c cargo test --locked -j4 -p lojix --lib \
  capture_028_rows::whole_job_and_configuration_payloads -- --exact
(cd "$D/rows" && sha256sum -c "$FIXTURES/SHA256SUMS")
nice -n 19 nix shell -j4 --cores 4 "github:LiGoldragon/build-base/$BASE#toolchain" \
  -c cargo test --locked -j4 -p lojix --lib \
  released_store_witness::write_and_readback_cold_files -- --exact
cmp "$D/stores/configuration-defaults-horizon.matrix" \
    "$FIXTURES/configuration-defaults-horizon.matrix"
```

To reproduce the negative row in a separate scratch copy, restore the
synchronization described above in `src/prior.datom` and rerun the first
test. Its `rows/deploy-host.rkyv` must equal `deploy-host-unknown-peer.rkyv`.
