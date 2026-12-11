use std::{fs, path::Path, process::Command};

use datom_codec::{Actualizing as _, Datomizable as _, Potential};
use lojix::ingress::{self as i, HardwareOutcome, InspectionRequest, TrialOpen};
use lojix::{Budgeted as _, DurableStore as _, Ingress, Store};
use lojix_fixtures::{HORIZON_0_12_STORE, HORIZON_0_18_STORE};
use protos::{Compactable as _, Protosizable as _};

fn invoke(request: InspectionRequest) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_lojix-inspect-store"))
        .arg(request.datomize(vec![]).protosize().compact())
        .output()
        .expect("run offline observation")
}

fn source(path: &Path) -> TrialOpen {
    TrialOpen {
        store_path: i::StorePath(path.display().to_string()),
    }
}

fn hardware_inspection(path: &Path) -> InspectionRequest {
    InspectionRequest::InspectHardware(i::InspectHardware {
        store_path: i::StorePath(path.display().to_string()),
        hardware_writer: i::HardwareWriter::Released028,
    })
}

fn parse_hardware(data: Vec<u8>) -> HardwareOutcome {
    Potential::<HardwareOutcome>::from(String::from_utf8(data).unwrap())
        .actualize(&mut Ingress::budget())
        .unwrap()
}

#[test]
fn obsolete_horizon_routes_are_parseable_but_never_run_the_028_interpreter() {
    for bytes in [HORIZON_0_18_STORE, HORIZON_0_12_STORE] {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("retained snapshot.memory");
        let sibling = file.with_extension("matrix");
        fs::write(&file, bytes).unwrap();
        fs::write(&sibling, b"unrelated").unwrap();

        let obsolete = [
            InspectionRequest::InspectHorizon(source(&file)),
            InspectionRequest::InterpretHorizon(i::InterpretHorizon {
                store_path: i::StorePath(file.display().to_string()),
                destination_path: i::DestinationPath(
                    directory
                        .path()
                        .join("interpreted.matrix")
                        .display()
                        .to_string(),
                ),
                row_interpretation_vector: vec![],
            }),
        ];
        for request in obsolete {
            let inventory = invoke(request);
            assert!(inventory.status.success());
            assert_eq!(
                parse_hardware(inventory.stdout),
                HardwareOutcome::Refused(i::HardwareRefusal::Requires028Interpreter)
            );
        }

        let trial = invoke(InspectionRequest::TrialOpen(source(&file)));
        assert!(!trial.status.success());
        assert!(String::from_utf8_lossy(&trial.stderr).contains("Requires028Interpreter"));
        assert_eq!(fs::read(file).unwrap(), bytes);
        assert_eq!(fs::read(sibling).unwrap(), b"unrelated");
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
    }
}

#[test]
fn a_current_store_has_an_empty_hardware_inventory_and_trial_does_not_rewrite_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cold.matrix");
    drop(Store::open(&path).unwrap());
    let before = fs::read(&path).unwrap();

    let inventory = invoke(hardware_inspection(&path));
    assert!(inventory.status.success());
    assert_eq!(
        parse_hardware(inventory.stdout),
        HardwareOutcome::Inventoried(i::HardwareInventory {
            hardware_row_observation_vector: vec![],
            hardware_receipt_vector: vec![],
        })
    );

    let trial = invoke(InspectionRequest::TrialOpen(source(&path)));
    assert!(
        trial.status.success(),
        "{}",
        String::from_utf8_lossy(&trial.stderr)
    );
    let trial_outcome =
        Potential::<i::TrialOutcome>::from(String::from_utf8(trial.stdout).unwrap())
            .actualize(&mut Ingress::budget())
            .unwrap();
    let i::TrialOutcome::TrialOpened(report) = trial_outcome else {
        panic!("unknown trial outcome")
    };
    assert!(report.store_upgrade_option.is_none());
    assert!(report.quarantine_count_vector.is_empty());
    assert!(!report.configuration_rebuilt.0);
    assert_eq!(report.deploy_job_count.0, 0);
    assert!(report.interpretation_case_vector.is_empty());
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn trial_will_not_create_a_missing_source_or_copy_a_store_held_by_a_writer() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("missing.matrix");
    let result = invoke(InspectionRequest::TrialOpen(source(&file)));
    assert!(!result.status.success());
    assert!(!file.exists());

    drop(Store::open(&file).unwrap());
    // Keep this process's writer alive while the child attempts the cold copy.
    let writer = Store::open(&file).unwrap();
    let held = invoke(InspectionRequest::TrialOpen(source(&file)));
    assert!(!held.status.success());
    drop(writer);
}
