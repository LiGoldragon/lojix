use crate::inspected_text::{NixStorePath, StoreItemShape as _};
use crate::runtime_model::HostDeployAction;
use std::collections::BTreeMap;

pub(crate) const RUNNING_SYSTEM: &str = "/run/current-system";
pub(crate) const SYSTEM_PROFILE: &str = "/nix/var/nix/profiles/system";
pub(crate) const BOOTED_SYSTEM: &str = "/run/booted-system";
pub(crate) const BOOT_OBSERVATION: &str = include_str!("activation-boot-observation.sh");
pub(crate) const SERVICE_OBSERVATION: &str = include_str!("activation-service-observation.sh");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ActivationMeasure {
    Test,
    Switch,
    BootProfile,
    BootOnce,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Fact {
    Running,
    Profile,
    Persistent,
    Armed,
    Booted,
    OverridesCleared,
    RebootedAfterArming,
    ServicesFinished,
    BootUnitWorking,
}

pub(crate) trait DescribingActivationFact {
    fn label(self) -> &'static str;
    fn carries_path(self) -> bool;
}

impl DescribingActivationFact for Fact {
    fn label(self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Profile => "PROFILE",
            Self::Persistent => "PERSISTENT",
            Self::Armed => "ARMED",
            Self::Booted => "BOOTED",
            Self::OverridesCleared => "OVERRIDES-CLEARED",
            Self::RebootedAfterArming => "REBOOTED-AFTER-ARMING",
            Self::ServicesFinished => "SERVICES-FINISHED",
            Self::BootUnitWorking => "BOOT-UNIT-WORKING",
        }
    }

    fn carries_path(self) -> bool {
        !matches!(
            self,
            Self::OverridesCleared
                | Self::RebootedAfterArming
                | Self::ServicesFinished
                | Self::BootUnitWorking
        )
    }
}

const FACTS: &[Fact] = &[
    Fact::Running,
    Fact::Profile,
    Fact::Persistent,
    Fact::Armed,
    Fact::Booted,
    Fact::OverridesCleared,
    Fact::RebootedAfterArming,
    Fact::ServicesFinished,
    Fact::BootUnitWorking,
];

#[derive(Clone, Copy)]
enum Required {
    Closure(Fact),
    BootedFallback,
    Yes(Fact),
}
use Required::{BootedFallback, Closure, Yes};

#[derive(Clone, Copy, PartialEq, Eq)]
enum WitnessMoment {
    Effect,
    SpentOneShot,
}

struct EndMeasure {
    action: ActivationMeasure,
    moment: WitnessMoment,
    requires: &'static [Required],
}

// Each row is a complete witness. A one-shot's persistent selection is
// its fallback, not evidence that it was armed.
const END_MEASURES: &[EndMeasure] = &[
    EndMeasure {
        action: ActivationMeasure::Test,
        moment: WitnessMoment::Effect,
        requires: &[Closure(Fact::Running), Yes(Fact::ServicesFinished)],
    },
    EndMeasure {
        action: ActivationMeasure::Switch,
        moment: WitnessMoment::Effect,
        requires: &[
            Closure(Fact::Running),
            Closure(Fact::Profile),
            Closure(Fact::Persistent),
            Yes(Fact::OverridesCleared),
            Yes(Fact::ServicesFinished),
        ],
    },
    EndMeasure {
        action: ActivationMeasure::BootProfile,
        moment: WitnessMoment::Effect,
        requires: &[
            Closure(Fact::Profile),
            Closure(Fact::Persistent),
            Yes(Fact::OverridesCleared),
        ],
    },
    EndMeasure {
        action: ActivationMeasure::BootOnce,
        moment: WitnessMoment::Effect,
        requires: &[Closure(Fact::Profile), Closure(Fact::Armed), BootedFallback],
    },
    EndMeasure {
        action: ActivationMeasure::BootOnce,
        moment: WitnessMoment::SpentOneShot,
        requires: &[
            Yes(Fact::RebootedAfterArming),
            Closure(Fact::Profile),
            Closure(Fact::Booted),
        ],
    },
];

pub(crate) struct ReadLink {
    pub(crate) fact: Fact,
    pub(crate) path: &'static str,
}

const RUNNING: ReadLink = ReadLink {
    fact: Fact::Running,
    path: RUNNING_SYSTEM,
};
const PROFILE: ReadLink = ReadLink {
    fact: Fact::Profile,
    path: SYSTEM_PROFILE,
};
const BOOTED: ReadLink = ReadLink {
    fact: Fact::Booted,
    path: BOOTED_SYSTEM,
};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ActivationReading {
    Matches,
    Differs(String),
    Unreadable(String),
    Working,
}

#[derive(Default)]
pub(crate) struct ActivationFacts(BTreeMap<Fact, String>);

pub(crate) trait MeasuringActivation: Sized {
    fn for_action(action: HostDeployAction) -> Option<Self>;
    fn links(self) -> &'static [ReadLink];
    fn end(self, facts: &ActivationFacts, closure: &str) -> ActivationReading;
    fn end_with_reserved_name(self, facts: &ActivationFacts, closure: &str) -> ActivationReading;
}

impl MeasuringActivation for ActivationMeasure {
    fn for_action(action: HostDeployAction) -> Option<Self> {
        match action {
            HostDeployAction::TestActivation => Some(Self::Test),
            HostDeployAction::ActivateNow => Some(Self::Switch),
            HostDeployAction::SetBootProfile => Some(Self::BootProfile),
            HostDeployAction::ScheduleBootOnce => Some(Self::BootOnce),
            HostDeployAction::Evaluate | HostDeployAction::Realize => None,
        }
    }

    fn links(self) -> &'static [ReadLink] {
        match self {
            Self::Test => &[RUNNING],
            Self::Switch => &[RUNNING, PROFILE],
            Self::BootProfile => &[PROFILE],
            Self::BootOnce => &[PROFILE, BOOTED],
        }
    }

    fn end(self, facts: &ActivationFacts, closure: &str) -> ActivationReading {
        let moment = if self == Self::BootOnce {
            match facts.0.get(&Fact::BootUnitWorking).map(String::as_str) {
                Some("yes") => return ActivationReading::Working,
                Some("no") => {}
                _ => {
                    return ActivationReading::Unreadable(
                        "the boot-once unit could not be read".into(),
                    );
                }
            }
            match facts.0.get(&Fact::Armed).map(String::as_str) {
                Some("-") => WitnessMoment::SpentOneShot,
                Some(_) => WitnessMoment::Effect,
                None => {
                    return ActivationReading::Unreadable(
                        "the one-shot selection could not be read".into(),
                    );
                }
            }
        } else {
            WitnessMoment::Effect
        };
        let row = END_MEASURES
            .iter()
            .find(|row| row.action == self && row.moment == moment)
            .expect("each activation measure has its requirements");
        let mut differences = Vec::new();
        let mut unreadable = Vec::new();
        for requirement in row.requires {
            let check = facts.check(*requirement, closure);
            if matches!(requirement, Yes(Fact::RebootedAfterArming))
                && let Err(reading) = check
            {
                return reading;
            }
            match check {
                Err(ActivationReading::Differs(detail)) => differences.push(detail),
                Err(ActivationReading::Unreadable(detail)) => unreadable.push(detail),
                _ => {}
            }
        }
        if !unreadable.is_empty() {
            ActivationReading::Unreadable(unreadable.join("; "))
        } else if !differences.is_empty() {
            ActivationReading::Differs(differences.join("; "))
        } else {
            ActivationReading::Matches
        }
    }

    fn end_with_reserved_name(self, facts: &ActivationFacts, closure: &str) -> ActivationReading {
        if self != Self::BootOnce
            || facts.0.get(&Fact::BootUnitWorking).map(String::as_str) != Some("no")
        {
            return self.end(facts, closure);
        }
        let Some(profile) = facts.0.get(&Fact::Profile) else {
            return ActivationReading::Unreadable("PROFILE could not be read".into());
        };
        let Some(armed) = facts.0.get(&Fact::Armed).map(String::as_str) else {
            return ActivationReading::Unreadable(
                "the one-shot selection could not be read".into(),
            );
        };
        if armed == closure {
            // Never fail a job whose target can still boot. A matching
            // armed row can prove success; a discrepancy holds it instead.
            return match self.end(facts, closure) {
                ActivationReading::Differs(detail) => ActivationReading::Unreadable(format!(
                    "the target remains armed as the one-shot: {detail}"
                )),
                reading => reading,
            };
        }
        if profile != closure {
            let selection = if armed == "-" {
                "no one-shot is armed".to_owned()
            } else {
                format!("the one-shot points to {armed}")
            };
            return ActivationReading::Differs(format!(
                "the system profile is {profile}, not the target {closure}; {selection}; no retained activation receipt was available"
            ));
        }
        if armed != "-" {
            return ActivationReading::Unreadable(
                "the profile matches, but a different one-shot is armed and no retained activation receipt was available"
                    .into(),
            );
        }
        self.end(facts, closure)
    }
}

pub(crate) trait ReadingActivationFacts: Sized {
    fn from_output(output: &str) -> Result<Self, String>;
}

trait CheckingActivationFact {
    fn check(&self, required: Required, closure: &str) -> Result<(), ActivationReading>;
}

impl ReadingActivationFacts for ActivationFacts {
    fn from_output(output: &str) -> Result<Self, String> {
        let mut facts = BTreeMap::new();
        for line in output.lines() {
            let (label, value) = line
                .split_once('\t')
                .ok_or_else(|| "malformed node observation".to_string())?;
            let fact = *FACTS
                .iter()
                .find(|fact| fact.label() == label)
                .ok_or_else(|| format!("unknown node observation: {label}"))?;
            let valid = if fact.carries_path() {
                NixStorePath::from(value).is_canonical_item_root()
                    || fact == Fact::Armed && value == "-"
            } else {
                matches!(value, "yes" | "no")
            };
            if !valid || facts.insert(fact, value.to_owned()).is_some() {
                return Err(format!("invalid or repeated node observation: {label}"));
            }
        }
        Ok(Self(facts))
    }
}

impl CheckingActivationFact for ActivationFacts {
    fn check(&self, required: Required, closure: &str) -> Result<(), ActivationReading> {
        let get = |fact: Fact| {
            self.0.get(&fact).map(String::as_str).ok_or_else(|| {
                ActivationReading::Unreadable(format!("{} could not be read", fact.label()))
            })
        };
        let (fact, expected) = match required {
            Closure(fact) => (fact, closure),
            Yes(fact) => (fact, "yes"),
            BootedFallback => {
                let booted = get(Fact::Booted)?;
                if booted == closure {
                    return Err(ActivationReading::Differs(
                        "one-shot fallback is not distinct from the target".into(),
                    ));
                }
                (Fact::Persistent, booted)
            }
        };
        let value = get(fact)?;
        if value == expected {
            Ok(())
        } else {
            let label = fact.label();
            let detail = if fact == Fact::Booted {
                format!("booted {value} instead of one-shot target {expected}")
            } else {
                format!("{label} is {value}, expected {expected}")
            };
            Err(ActivationReading::Differs(detail))
        }
    }
}

pub(crate) struct ActivationReservationDeadline {
    pub(crate) duration: std::time::Duration,
}

pub(crate) trait ReadingReservationDeadline: Sized {
    fn from_owner() -> Result<Self, String>;
}

impl ReadingReservationDeadline for ActivationReservationDeadline {
    fn from_owner() -> Result<Self, String> {
        let key = include_str!("../data/activation-reservation-environment").trim_ascii_end();
        let override_path = std::env::var_os(key).map(std::path::PathBuf::from);
        let value;
        let duration = if let Some(path) = override_path {
            if !path.is_absolute() {
                return Err(format!("{key} must be an absolute path"));
            }
            value = std::fs::read_to_string(path).map_err(|error| error.to_string())?;
            value.as_str()
        } else {
            include_str!("../data/activation-reservation-seconds")
        };
        duration
            .trim_ascii()
            .parse::<std::num::NonZeroU32>()
            .map(|seconds| Self {
                duration: std::time::Duration::from_secs(u64::from(seconds.get())),
            })
            .map_err(|_| {
                "activation reservation deadline must be a positive number of seconds".into()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::process::Command;

    const CANDIDATE: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-candidate";
    const PRIOR: &str = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-prior";
    const GUID: &str = "4a67b082-0a4c-41cf-b6c7-440b29bb8c4f";

    fn reading(measure: ActivationMeasure, output: String) -> ActivationReading {
        measure.end(&ActivationFacts::from_output(&output).unwrap(), CANDIDATE)
    }

    #[test]
    fn fenced_boot_once_requires_a_readable_differing_profile_and_non_target_one_shot() {
        let observe = |unit: &str, profile: Option<&str>, armed: Option<&str>, reboot: &str| {
            let mut output = format!("BOOT-UNIT-WORKING\t{unit}\n");
            if let Some(profile) = profile {
                output.push_str(&format!("PROFILE\t{profile}\n"));
            }
            if let Some(armed) = armed {
                output.push_str(&format!("ARMED\t{armed}\n"));
            }
            output.push_str(reboot);
            ActivationMeasure::BootOnce
                .end_with_reserved_name(&ActivationFacts::from_output(&output).unwrap(), CANDIDATE)
        };
        for armed in ["-", PRIOR] {
            let ActivationReading::Differs(reason) = observe("no", Some(PRIOR), Some(armed), "")
            else {
                panic!("a fenced mismatch with a non-target one-shot proves a failure");
            };
            assert!(
                reason.contains("no retained activation receipt was available"),
                "{reason}"
            );
            assert!(reason.contains("one-shot"), "{reason}");
            assert!(!reason.contains("; +"), "{reason}");
        }
        for result in [
            observe("no", Some(PRIOR), Some(CANDIDATE), ""),
            observe("no", Some(PRIOR), None, ""),
            observe("no", None, Some("-"), "REBOOTED-AFTER-ARMING\tno\n"),
            observe("no", Some(CANDIDATE), Some("-"), ""),
            observe("no", Some(CANDIDATE), Some(PRIOR), ""),
        ] {
            assert!(
                matches!(result, ActivationReading::Unreadable(_)),
                "{result:?}"
            );
        }
        assert_eq!(
            observe("yes", Some(PRIOR), Some("-"), ""),
            ActivationReading::Working
        );
        assert_eq!(
            observe(
                "no",
                Some(CANDIDATE),
                Some(CANDIDATE),
                &format!("BOOTED\t{PRIOR}\nPERSISTENT\t{PRIOR}\n"),
            ),
            ActivationReading::Matches
        );
        let wrong_boot = observe(
            "no",
            Some(CANDIDATE),
            Some("-"),
            &format!("REBOOTED-AFTER-ARMING\tyes\nBOOTED\t{PRIOR}\n"),
        );
        assert!(
            matches!(wrong_boot, ActivationReading::Differs(reason) if reason.contains("instead of one-shot target"))
        );
    }

    #[test]
    fn switch_and_test_use_distinct_measures_and_both_require_finished_services() {
        use ActivationMeasure::{Switch, Test};
        let running = format!("RUNNING\t{CANDIDATE}\nSERVICES-FINISHED\tyes\n");
        let switch = |profile, persistent, overrides| {
            format!(
                "{running}PROFILE\t{profile}\nPERSISTENT\t{persistent}\nOVERRIDES-CLEARED\t{overrides}\n"
            )
        };
        assert_eq!(reading(Test, running.clone()), ActivationReading::Matches);
        assert!(matches!(
            reading(Switch, running.clone()),
            ActivationReading::Unreadable(_)
        ));
        assert_eq!(
            reading(Switch, switch(CANDIDATE, CANDIDATE, "yes")),
            ActivationReading::Matches
        );
        for output in [
            switch(PRIOR, CANDIDATE, "yes"),
            switch(CANDIDATE, PRIOR, "yes"),
            switch(CANDIDATE, CANDIDATE, "no"),
        ] {
            assert!(matches!(
                reading(Switch, output),
                ActivationReading::Differs(_)
            ));
        }
        assert!(matches!(
            reading(Test, running.replace("\tyes", "\tno")),
            ActivationReading::Differs(_)
        ));
        assert!(matches!(
            reading(
                Switch,
                switch(CANDIDATE, CANDIDATE, "yes")
                    .replace("SERVICES-FINISHED\tyes", "SERVICES-FINISHED\tno")
            ),
            ActivationReading::Differs(_)
        ));
        assert!(ActivationFacts::from_output(&format!("{running}RUNNING\t{PRIOR}\n")).is_err());
    }

    #[test]
    fn every_unfinished_work_list_prevents_claiming_the_switch_finished() {
        let directory = tempfile::tempdir().unwrap();
        let script = SERVICE_OBSERVATION.replace("/run/nixos", directory.path().to_str().unwrap());
        let read = || {
            Command::new("/bin/sh")
                .arg("-ec")
                .arg(&script)
                .output()
                .unwrap()
                .stdout
        };
        assert_eq!(read(), b"SERVICES-FINISHED\tyes\n");
        for list in ["start-list", "restart-list", "reload-list"] {
            let path = directory.path().join(list);
            fs::write(&path, "test.service\n").unwrap();
            assert_eq!(read(), b"SERVICES-FINISHED\tno\n");
            fs::remove_file(path).unwrap();
        }
    }

    struct BootNode {
        root: tempfile::TempDir,
    }

    impl BootNode {
        fn new(default: &str) -> Self {
            let root = tempfile::tempdir().unwrap();
            let node = Self { root };
            for directory in ["loader/entries", "efivars"] {
                fs::create_dir_all(node.root.path().join(directory)).unwrap();
            }
            fs::write(
                node.root.path().join("loader/loader.conf"),
                format!("default {default}\n"),
            )
            .unwrap();
            for (entry, closure) in [("new+3-0.conf", CANDIDATE), ("prior.conf", PRIOR)] {
                fs::write(
                    node.root.path().join("loader/entries").join(entry),
                    format!("options quiet init={closure}/init\n"),
                )
                .unwrap();
            }
            node.firmware("Info", "systemd-boot");
            node
        }

        fn firmware(&self, suffix: &str, value: &str) {
            let mut entry = vec![7, 0, 0, 0];
            entry.extend(value.encode_utf16().chain([0]).flat_map(u16::to_le_bytes));
            fs::write(
                self.root
                    .path()
                    .join(format!("efivars/Loader{suffix}-{GUID}")),
                entry,
            )
            .unwrap();
        }

        fn read(
            &self,
            action: ActivationMeasure,
            booted: &str,
            journal_boot: &str,
        ) -> ActivationReading {
            let unit = if action == ActivationMeasure::BootOnce {
                "exact-scheduling-unit.service"
            } else {
                ""
            };
            let loader = self.root.path().join("loader");
            let firmware = self.root.path().join("efivars");
            let boot_id = self.root.path().join("boot_id");
            fs::write(&boot_id, "11111111-1111-1111-1111-111111111111\n").unwrap();
            let script = BOOT_OBSERVATION
                .replace("/boot/loader", loader.to_str().unwrap())
                .replace("/sys/firmware/efi/efivars", firmware.to_str().unwrap())
                .replace("/proc/sys/kernel/random/boot_id", boot_id.to_str().unwrap());
            let state = if self.root.path().join("arming").exists() {
                "activating"
            } else {
                "inactive"
            };
            let output = Command::new("/bin/sh")
                .arg("-ec")
                .arg(format!(
                    "systemctl() {{ printf '%s\\n' 'LoadState=loaded' 'ActiveState={state}' 'SubState=dead'; }}\n\
                     journalctl() {{ [ \"$#\" -gt 0 ] || return 1; for argument; do :; done; \
                     [ \"$argument\" = '_SYSTEMD_UNIT=exact-scheduling-unit.service' ] || return 2; \
                     printf '%s\\n' '{journal_boot}'; }}\n\
                     boot_once_unit='{unit}'\nprintf 'PROFILE\\t%s\\nBOOTED\\t%s\\n' '{CANDIDATE}' '{booted}'\n{}\n{script}",
                     crate::systemd_boot::SELECTION,
                ))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            reading(action, String::from_utf8(output.stdout).unwrap())
        }
    }

    #[test]
    fn boot_profile_needs_persistent_selection_and_cleared_overrides_without_running() {
        let staged = BootNode::new("new.conf");
        let not_staged = BootNode::new("prior.conf");
        let action = ActivationMeasure::BootProfile;
        assert_eq!(staged.read(action, PRIOR, ""), ActivationReading::Matches);
        assert!(matches!(
            not_staged.read(action, PRIOR, ""),
            ActivationReading::Differs(_)
        ));
        staged.firmware("EntryOneShot", "new.conf");
        assert!(matches!(
            staged.read(action, PRIOR, ""),
            ActivationReading::Differs(_)
        ));
        assert!(matches!(
            reading(action, format!("PROFILE\t{CANDIDATE}\n")),
            ActivationReading::Unreadable(_)
        ));
    }

    #[test]
    fn boot_once_needs_an_armed_target_and_the_booted_fallback_before_reboot() {
        let staged = BootNode::new("new.conf");
        let action = ActivationMeasure::BootOnce;
        assert!(matches!(
            staged.read(action, PRIOR, ""),
            ActivationReading::Unreadable(_)
        ));
        staged.firmware("EntryOneShot", "new.conf");
        assert!(matches!(
            staged.read(action, PRIOR, ""),
            ActivationReading::Differs(_)
        ));
        staged.firmware("EntryPreferred", "prior.conf");
        assert_eq!(staged.read(action, PRIOR, ""), ActivationReading::Matches);
        staged.firmware("EntryOneShot", "prior.conf");
        assert!(matches!(
            staged.read(action, PRIOR, ""),
            ActivationReading::Differs(_)
        ));
    }

    #[test]
    fn boot_once_does_not_infer_an_end_while_its_unit_is_working() {
        let node = BootNode::new("new.conf");
        fs::write(node.root.path().join("arming"), "").unwrap();
        assert_eq!(
            node.read(ActivationMeasure::BootOnce, PRIOR, ""),
            ActivationReading::Working
        );
    }

    #[test]
    fn consumed_boot_once_uses_booted_not_running_and_proves_the_reboot() {
        let staged = BootNode::new("new.conf");
        let action = ActivationMeasure::BootOnce;
        let before_restart = "_BOOT_ID=11111111111111111111111111111111";
        let after_restart = "_BOOT_ID=22222222222222222222222222222222";
        assert!(matches!(
            staged.read(action, CANDIDATE, ""),
            ActivationReading::Unreadable(_)
        ));
        assert!(matches!(
            staged.read(action, CANDIDATE, before_restart),
            ActivationReading::Differs(_)
        ));
        assert_eq!(
            staged.read(action, CANDIDATE, after_restart),
            ActivationReading::Matches
        );
        assert!(matches!(
            staged.read(action, PRIOR, after_restart),
            ActivationReading::Differs(detail) if detail.contains(&format!("booted {PRIOR} instead"))
        ));
    }
}
