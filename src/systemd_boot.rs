//! The systemd-boot reader runs where the boot files are, in every script
//! that reads the generated NixOS boot order.

pub(crate) const SELECTION: &str = include_str!("systemd-boot-selection.sh");

/// The shell, not systemd, expands the inline BootOnce program.
pub(crate) const LITERAL_EXEC_ARGUMENTS: &str = "--expand-environment=no";

#[cfg(test)]
pub(crate) mod fixture {
    use std::fs;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::PathBuf;
    use std::process::{Command, Output};

    pub(crate) struct BootOnceFixture(tempfile::TempDir);

    impl BootOnceFixture {
        pub(crate) fn new(order: &str, files: &[&str]) -> Self {
            let fixture = Self(tempfile::tempdir().expect("boot once fixture"));
            let root = fixture.0.path();
            fs::create_dir_all(root.join("closure/bin")).expect("closure");
            fs::create_dir_all(fixture.entries()).expect("entries");
            fs::create_dir(root.join("programs")).expect("programs");
            fs::create_dir(root.join("efivars")).expect("fixture firmware");
            fs::write(
                root.join("efivars/LoaderFeatures-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f"),
                [7, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0],
            )
            .expect("firmware advertises a preferred entry");
            fs::write(root.join("profile"), "running").expect("profile");
            fs::write(root.join("boot files/loader.conf"), order).expect("order");
            for file in files {
                fs::write(
                    fixture.entries().join(file),
                    "title Test\nversion Generation 1\n",
                )
                .expect("entry");
            }
            for (program, body) in [
                (
                    "closure/bin/switch-to-configuration",
                    r#"[ "$1" = boot ] || exit 1
                    if [ -e "$FIXTURE_ROOT/staged-order" ]; then
                      cp "$FIXTURE_ROOT/staged-order" "$FIXTURE_ROOT/boot files/loader.conf"
                    fi"#,
                ),
                (
                    "programs/nix-env",
                    "printf staged > \"$FIXTURE_ROOT/profile\"",
                ),
                (
                    "programs/bootctl",
                    r#"case "$1" in
                      status) printf '  Current Entry: nixos-old.conf\n' ;;
                      set-preferred)
                        printf '%s\n' "$*"
                        [ ! -e "$FIXTURE_ROOT/refuse-hold" ] || exit 37 ;;
                      set-oneshot) printf '%s\n' "$*" ;;
                      *) exit 38 ;;
                    esac"#,
                ),
            ] {
                let path = root.join(program);
                fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("program");
                fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("executable");
            }
            fixture
        }

        pub(crate) fn entries(&self) -> PathBuf {
            self.0.path().join("boot files/entries")
        }

        pub(crate) fn closure(&self) -> PathBuf {
            self.0.path().join("closure")
        }

        pub(crate) fn staged_order(&self, order: &str) {
            fs::write(self.0.path().join("staged-order"), order).expect("staged order");
        }

        pub(crate) fn refuse_hold(&self) {
            fs::write(self.0.path().join("refuse-hold"), "").expect("refuse the hold");
        }

        pub(crate) fn profile_and_order(&self) -> (String, String) {
            let read = |name| fs::read_to_string(self.0.path().join(name)).expect("fixture state");
            (read("profile"), read("boot files/loader.conf"))
        }

        pub(crate) fn run(&self, script: &str) -> Output {
            let path = std::env::join_paths([self.0.path().join("programs")].into_iter().chain(
                std::env::split_paths(&std::env::var_os("PATH").expect("PATH")),
            ))
            .expect("fixture PATH");
            Command::new("/bin/sh")
                .arg("-ec")
                .arg(script.replace("/sys/firmware/efi/efivars", "\"$FIXTURE_ROOT/efivars\""))
                .env("PATH", path)
                .env("FIXTURE_ROOT", self.0.path())
                .env("FIXTURE_ENTRIES", self.entries())
                .output()
                .expect("boot once script")
        }
    }
}
