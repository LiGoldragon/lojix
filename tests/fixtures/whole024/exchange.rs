use super::*;
use crate::hardware_upgrade::inventory::WholeArchive as _;
use crate::runtime_model::DeployJob;
use crate::{LojixDirectory, LojixTables as _};
use matrix_engine::UpgradeFault;

const RELEASED_STORE: &[u8] = include_bytes!("configuration-defaults-horizon.matrix");
const LIBRARY: &[u8] = include_bytes!("chosen.datom");

fn rehearsal(dir: &Path, source: &Path) -> InterpretHardware {
    let library = dir.join("operator-library.datom");
    std::fs::write(&library, LIBRARY).unwrap();
    let inventory = ColdInventory::read(source).unwrap().report();
    let decisions = inventory
        .hardware_row_observation_vector
        .into_iter()
        .map(|row| {
            let id = row.hardware_row_identity;
            let resolution = match row.hardware_need {
                HardwareNeed::NoHorizon => HardwareResolution::WithoutHorizon,
                HardwareNeed::EmbeddedLibrary => unreachable!("0.28 rows do not carry a library"),
                HardwareNeed::LibraryRequired => {
                    HardwareResolution::WithLibrary(HardwareLibrarySource {
                        hardware_library_name: HardwareLibraryName(id.stored_key.0.clone()),
                        library_path: LibraryPath(library.display().to_string()),
                        library_sha256: LibrarySha256(LIBRARY.sha256()),
                    })
                }
            };
            HardwareRowDecision {
                hardware_row_identity: id,
                hardware_resolution: resolution,
            }
        })
        .collect();
    InterpretHardware {
        store_path: StorePath(source.display().to_string()),
        destination_path: DestinationPath(dir.join("finished.matrix").display().to_string()),
        hardware_writer: HardwareWriter::Released028,
        hardware_row_decision_vector: decisions,
    }
}

#[test]
fn real_writer_history_rebuilds_every_successor_and_its_retained_library() {
    use crate::{DeploymentLedger as _, DurableStore as _, NexusPersistable as _, Store};
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.matrix");
    std::fs::write(&source, RELEASED_STORE).unwrap();
    let request = rehearsal(dir.path(), &source);
    let target = Path::new(&request.destination_path.0);
    assert!(
        matches!(request.interpret().unwrap(), HardwareOutcome::Interpreted(ref report) if report.hardware_row_observation_vector.is_empty() && report.hardware_receipt_vector.len() == 3)
    );
    let before = {
        let evidence = dir.path().join("history.matrix");
        std::fs::copy(&source, &evidence).unwrap();
        let db = MatrixDatabase::open_lojix(&evidence).unwrap();
        db.versioned_commit_log().unwrap()
    };
    let mut db = MatrixDatabase::open_lojix(target).unwrap();
    // The interpreted store holds the target-tools family as 0.29 wrote it;
    // opening carries it to the current layout before registering, as here.
    {
        use crate::target_tools_upgrade::TargetToolsUpgrading as _;
        db.carry_target_tools().unwrap();
    }
    let after = db.versioned_commit_log().unwrap();
    assert!(after.len() > before.len());
    assert_eq!(after[..before.len()], before);
    let directory = LojixDirectory::register(&mut db, target).unwrap();
    db.rebuild_from_log(&directory).unwrap();
    assert_eq!(db.versioned_commit_log().unwrap(), after);
    drop(db);
    std::fs::remove_file(dir.path().join("operator-library.datom")).unwrap();
    let current = Store::open(target).unwrap();
    assert!(
        current
            .nexus_configuration_state()
            .unwrap()
            .meta_configure_occurred
    );
    let jobs: Vec<DeployJob> = current.deploy_jobs().unwrap();
    assert_eq!(jobs.len(), 5);
    let receipts = current.records::<LibraryReceipt>().unwrap();
    assert_eq!(receipts.len(), 3);
    assert!(receipts.iter().all(|r| r.library_source == LIBRARY));
    assert_eq!(std::fs::read(source).unwrap(), RELEASED_STORE);
}

#[test]
fn interrupted_family_commit_stays_in_the_private_copy_and_retry_uses_the_untouched_source() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.matrix");
    std::fs::write(&source, RELEASED_STORE).unwrap();
    let request = rehearsal(dir.path(), &source);
    {
        let private = tempfile::tempdir_in(dir.path()).unwrap();
        let copy = private.path().join("exchange.matrix");
        std::fs::copy(&source, &copy).unwrap();
        let plan = ColdInventory::read(&copy)
            .unwrap()
            .reconcile(&request.hardware_row_decision_vector)
            .unwrap();
        let mut db = MatrixDatabase::open_lojix(&copy).unwrap();
        db.interrupt_upgrade_at(UpgradeFault::AfterRowsWritten);
        assert!(matches!(
            plan.complete(&mut db, &copy),
            Err(Error::HorizonFamilyUpgrade(_))
        ));
        drop(db);
        assert!(matches!(
            ColdInventory::read(&copy),
            Err(HardwareRefusal::UnsupportedFamily)
        ));
    }
    assert!(!Path::new(&request.destination_path.0).exists());
    assert_eq!(std::fs::read(&source).unwrap(), RELEASED_STORE);
    assert!(matches!(
        request.interpret().unwrap(),
        HardwareOutcome::Interpreted(_)
    ));
}
