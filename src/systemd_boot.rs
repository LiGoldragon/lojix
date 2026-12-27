//! The systemd-boot reader runs where the boot files are, in every script
//! that reads the generated NixOS boot order.

pub(crate) const SELECTION: &str = include_str!("systemd-boot-selection.sh");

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
            fs::write(root.join("boot files/loader.conf"), order).expect("order");
            for file in files {
                fs::write(
                    fixture.entries().join(file),
                    "title Test\nversion Generation 1\n",
                )
                .expect("entry");
            }
            for (program, body) in [
                ("closure/bin/switch-to-configuration", "[ \"$1\" = boot ]"),
                ("programs/nix-env", "exit 0"),
                (
                    "programs/bootctl",
                    "if [ \"$1\" = status ]; then printf '  Current Entry: nixos-old.conf\\n'; else printf '%s\\n' \"$*\"; fi",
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

        pub(crate) fn run(&self, script: &str) -> Output {
            let path = std::env::join_paths([self.0.path().join("programs")].into_iter().chain(
                std::env::split_paths(&std::env::var_os("PATH").expect("PATH")),
            ))
            .expect("fixture PATH");
            Command::new("/bin/sh")
                .arg("-ec")
                .arg(script)
                .env("PATH", path)
                .env("FIXTURE_ENTRIES", self.entries())
                .output()
                .expect("boot once script")
        }
    }
}
