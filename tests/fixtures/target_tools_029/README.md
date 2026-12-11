# A store written by Lojix 0.29.0, for the 0.30 target-tools carry

`lojix-0.29.0-target-tools-mixed.matrix` is a whole Matrix store written by the
released Lojix 0.29.0 (commit `67da66ab`). Its target-tools family is the
three-tool row under identity `[15; 32]`: loginctl `/tools/with None and spaces/loginctl`,
systemd-run unset, bash `/tools/δ's bash`. Lojix 0.30 registers `[22; 32]` with
six tools and carries this row on open (`src/target_tools_upgrade.rs`);
`carry.rs` is that module's test and proves the edge over this file.

`capture.rs` is a capture-only test appended to the released `src/lib.rs`. It
opens `Store::open` on a new path, sets the two tools through the released
`TargetToolStoring::set_target_tool`, and drops the store. No running host or
production file supplied data. Two independent runs from fresh directories
produced byte-identical files:

```
db7a247ccdd0540019d69b2b1fae0f50ccb806698969f9b7afbc60a58048fe32  lojix-0.29.0-target-tools-mixed.matrix
```

## Reproducing the capture

On the builder, with `FIXTURES` the absolute path of this directory and `LOJIX`
a checkout holding `67da66ab`, in a fresh temporary directory:

```sh
D=$(mktemp -d)
mkdir "$D/writer" "$D/stores"
git -C "$LOJIX" archive 67da66ab | tar -x -C "$D/writer"
cd "$D/writer"
cat "$FIXTURES/capture.rs" >> src/lib.rs
export CARGO_TARGET_DIR="$D/target" RUST_TEST_THREADS=4
export STORE_PATH="$D/stores/lojix-0.29.0-target-tools-mixed.matrix"
BASE=$(jq -r '.nodes[.nodes.root.inputs.base].locked.rev' flake.lock)
nice -n 19 nix shell -j4 --cores 4 "github:LiGoldragon/build-base/$BASE#toolchain" \
  -c cargo test --locked -j4 -p lojix --lib \
  capture_029_target_tools::mixed_target_tools_store -- --exact
(cd "$D/stores" && sha256sum -c "$FIXTURES/SHA256SUMS")
```
