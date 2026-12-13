//! Black-box contract tests for the Lojix 0.28 -> 0.29 hardware edge.
//!
//! These tests deliberately build the store envelope with the 0.28 family
//! addresses and insert the byte-for-byte released rows.  They do not call
//! the frozen reader or a private conversion helper: the only entry point is
//! the two offline ingress commands, as an operator would use them.

use datom_codec::{Actualizing as _, Potential};
use lojix::ingress::{
    self as i, ArchiveSha256, EmbeddedFamily, HardwareInventory, HardwareLibraryName, HardwareNeed,
    HardwareOutcome, HardwareRefusal, HardwareResolution, HardwareRowDecision, HardwareRowIdentity,
    HardwareRowObservation, HardwareWriter, InspectHardware, InterpretHardware, LibraryPath,
    LibrarySha256, StorePath, StoredKey,
};
use lojix::{Budgeted as _, Ingress, OfflineCommand as _};
use matrix_engine::{
    Engine as MatrixDatabase, EngineOpen, FamilyName, SchemaHash, TableDescriptor, TableName,
    VersionedHistoryRetention, VersionedStoreName, VersioningPolicy,
};
use redb::{Database, ReadableDatabase as _, TableDefinition};
use sha2::{Digest as _, Sha256};
use std::path::{Path, PathBuf};

const JOB_TABLE: TableDefinition<String, &[u8]> = TableDefinition::new("deploy-job");
const CONFIGURATION_TABLE: TableDefinition<String, &[u8]> =
    TableDefinition::new("nexus-configuration");
const EVENT_LOG_TABLE: TableDefinition<String, &[u8]> = TableDefinition::new("event-log");
fn fixture(name: &str) -> Vec<u8> {
    match name {
        "deploy-host" => include_bytes!("fixtures/whole024/deploy-host.rkyv").to_vec(),
        "deploy-home" => include_bytes!("fixtures/whole024/deploy-home.rkyv").to_vec(),
        "deploy-no-submission" => {
            include_bytes!("fixtures/whole024/deploy-no-submission.rkyv").to_vec()
        }
        "deploy-host-no-horizon" => {
            include_bytes!("fixtures/whole024/deploy-host-no-horizon.rkyv").to_vec()
        }
        "deploy-home-no-horizon" => {
            include_bytes!("fixtures/whole024/deploy-home-no-horizon.rkyv").to_vec()
        }
        "configuration-no-defaults" => {
            include_bytes!("fixtures/whole024/configuration-no-defaults.rkyv").to_vec()
        }
        "configuration-defaults-no-horizon" => {
            include_bytes!("fixtures/whole024/configuration-defaults-no-horizon.rkyv").to_vec()
        }
        "configuration-defaults-horizon" => {
            include_bytes!("fixtures/whole024/configuration-defaults-horizon.rkyv").to_vec()
        }
        "configuration-open-horizon" => {
            include_bytes!("fixtures/whole024/configuration-open-horizon.rkyv").to_vec()
        }
        _ => panic!("unknown whole024 fixture {name}"),
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn library_path(temp: &Path) -> PathBuf {
    let path = temp.join("chosen.datom");
    std::fs::write(&path, include_bytes!("fixtures/whole024/chosen.datom"))
        .expect("write embedded library");
    path
}

fn library_digest() -> String {
    digest(include_bytes!("fixtures/whole024/chosen.datom"))
}

fn database(path: &Path) -> MatrixDatabase {
    MatrixDatabase::open(
        EngineOpen::new(path, matrix_engine::SchemaVersion::new(5)).with_versioning(
            VersioningPolicy::new(VersionedStoreName::new("lojix"))
                .with_retention(VersionedHistoryRetention::new(4096)),
        ),
    )
    .expect("create old store envelope")
}

/// Put the exact released family registrations and captured row bytes in a
/// cold store.  The 0.28 family hashes are intentionally not inferred from a
/// successful rkyv decode.
fn released_store(path: &Path, rows: &[(EmbeddedFamily, &str, &[u8])]) {
    let mut matrix = database(path);
    for (family, hash) in [
        (EmbeddedFamily::DeployJob, 16_u8),
        (EmbeddedFamily::NexusConfiguration, 17_u8),
    ] {
        matrix
            .register_table(TableDescriptor::<()>::new(
                TableName::new(family.table_name()),
                FamilyName::new(family.family_name()),
                SchemaHash::new([hash; 32]),
            ))
            .expect("released family registration");
    }
    drop(matrix);

    let database = Database::open(path).expect("open released envelope");
    let transaction = database.begin_write().expect("write released rows");
    for (family, key, bytes) in rows {
        let table = match family {
            EmbeddedFamily::DeployJob => JOB_TABLE,
            EmbeddedFamily::NexusConfiguration => CONFIGURATION_TABLE,
        };
        transaction
            .open_table(table)
            .expect("released row table")
            .insert((*key).to_owned(), *bytes)
            .expect("released row");
    }
    transaction.commit().expect("commit released rows");
}

// The generated ingress deliberately has no methods that expose the family
// address.  These names are the durable table/family names from the .28
// catalog and are kept in one test-local oracle.
trait FamilyNames {
    fn table_name(&self) -> &'static str;
    fn family_name(&self) -> &'static str;
}
impl FamilyNames for EmbeddedFamily {
    fn table_name(&self) -> &'static str {
        match self {
            Self::DeployJob => "deploy-job",
            Self::NexusConfiguration => "nexus-configuration",
        }
    }
    fn family_name(&self) -> &'static str {
        match self {
            Self::DeployJob => "DeployJobFamily",
            Self::NexusConfiguration => "NexusConfigurationFamily",
        }
    }
}

fn all_rows() -> Vec<(EmbeddedFamily, &'static str, &'static str, HardwareNeed)> {
    vec![
        (
            EmbeddedFamily::DeployJob,
            "701",
            "deploy-host",
            HardwareNeed::LibraryRequired,
        ),
        (
            EmbeddedFamily::DeployJob,
            "702",
            "deploy-home",
            HardwareNeed::LibraryRequired,
        ),
        (
            EmbeddedFamily::DeployJob,
            "703",
            "deploy-no-submission",
            HardwareNeed::NoHorizon,
        ),
        (
            EmbeddedFamily::DeployJob,
            "704",
            "deploy-host-no-horizon",
            HardwareNeed::NoHorizon,
        ),
        (
            EmbeddedFamily::DeployJob,
            "705",
            "deploy-home-no-horizon",
            HardwareNeed::NoHorizon,
        ),
        (
            EmbeddedFamily::NexusConfiguration,
            "desired",
            "configuration-no-defaults",
            HardwareNeed::NoHorizon,
        ),
        (
            EmbeddedFamily::NexusConfiguration,
            "desired",
            "configuration-defaults-no-horizon",
            HardwareNeed::NoHorizon,
        ),
        (
            EmbeddedFamily::NexusConfiguration,
            "desired",
            "configuration-defaults-horizon",
            HardwareNeed::LibraryRequired,
        ),
        (
            EmbeddedFamily::NexusConfiguration,
            "desired",
            "configuration-open-horizon",
            HardwareNeed::LibraryRequired,
        ),
    ]
}

fn command_outcome(command: i::InspectionRequest) -> HardwareOutcome {
    let text = command.run().expect("offline command");
    Potential::<HardwareOutcome>::from(text)
        .actualize(&mut Ingress::budget())
        .expect("hardware outcome datom")
}

fn identity(family: EmbeddedFamily, key: &str, bytes: &[u8]) -> HardwareRowIdentity {
    HardwareRowIdentity {
        embedded_family: family,
        stored_key: StoredKey(key.to_owned()),
        archive_sha256: ArchiveSha256(digest(bytes)),
    }
}

fn decision_named(
    id: HardwareRowIdentity,
    need: HardwareNeed,
    library: &Path,
    name: &str,
    library_sha256: String,
) -> HardwareRowDecision {
    let hardware_resolution = match need {
        HardwareNeed::NoHorizon => HardwareResolution::WithoutHorizon,
        HardwareNeed::EmbeddedLibrary => unreachable!("0.28 rows do not carry a library"),
        HardwareNeed::LibraryRequired => {
            HardwareResolution::WithLibrary(i::HardwareLibrarySource {
                hardware_library_name: HardwareLibraryName(name.into()),
                library_path: LibraryPath(library.display().to_string()),
                library_sha256: LibrarySha256(library_sha256),
            })
        }
    };
    HardwareRowDecision {
        hardware_row_identity: id,
        hardware_resolution,
    }
}

fn decision(id: HardwareRowIdentity, need: HardwareNeed, library: &Path) -> HardwareRowDecision {
    decision_named(id, need, library, "chosen", library_digest())
}

fn five_job_store(path: &Path) {
    let rows = all_rows()
        .into_iter()
        .filter(|(family, _, _, _)| family == &EmbeddedFamily::DeployJob)
        .map(|(family, key, file, _)| (family, key, fixture(file)))
        .collect::<Vec<_>>();
    released_store(
        path,
        &rows
            .iter()
            .map(|(family, key, bytes)| (family.clone(), *key, bytes.as_slice()))
            .collect::<Vec<_>>(),
    );
    let database = Database::open(path).expect("open unrelated-row envelope");
    let transaction = database.begin_write().expect("write unrelated row");
    let unrelated: &[u8] = b"authority-and-history";
    transaction
        .open_table(EVENT_LOG_TABLE)
        .expect("unrelated event-log table")
        .insert("untouched".to_owned(), unrelated)
        .expect("unrelated event-log row");
    transaction.commit().expect("commit unrelated row");
}

#[test]
fn inspect_published_rows_is_read_only_and_reports_frozen_need_and_digest() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("released.matrix");
    five_job_store(&source);
    let before = std::fs::read(&source).unwrap();

    let outcome = command_outcome(i::InspectionRequest::InspectHardware(InspectHardware {
        store_path: StorePath(source.display().to_string()),
        hardware_writer: HardwareWriter::Released028,
    }));
    let expected = all_rows()
        .into_iter()
        .filter(|(family, _, _, _)| family == &EmbeddedFamily::DeployJob)
        .map(|(family, key, file, need)| HardwareRowObservation {
            hardware_row_identity: identity(family, key, &fixture(file)),
            hardware_need: need,
        })
        .collect();
    assert_eq!(
        outcome,
        HardwareOutcome::Inventoried(HardwareInventory {
            hardware_row_observation_vector: expected,
            hardware_receipt_vector: vec![],
        })
    );
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn inspect_rejects_preview_and_unknown_provenance_before_decoding() {
    let temp = tempfile::tempdir().unwrap();
    let missing = temp.path().join("does-not-exist");
    for (hardware_writer, refusal) in [
        (HardwareWriter::Preview025, HardwareRefusal::Preview025),
        (HardwareWriter::Preview026, HardwareRefusal::Preview026),
        (HardwareWriter::Unknown, HardwareRefusal::UnknownWriter),
    ] {
        let outcome = command_outcome(i::InspectionRequest::InspectHardware(InspectHardware {
            store_path: StorePath(missing.display().to_string()),
            hardware_writer,
        }));
        assert_eq!(outcome, HardwareOutcome::Refused(refusal));
    }
}

#[test]
fn interpret_all_job_rows_binds_each_library_row_and_never_clobbers_source() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("released.matrix");
    let destination = temp.path().join("interpreted.matrix");
    five_job_store(&source);
    let library = library_path(temp.path());
    let before = std::fs::read(&source).unwrap();
    let decisions = all_rows()
        .into_iter()
        .filter(|(family, _, _, _)| family == &EmbeddedFamily::DeployJob)
        .map(|(family, key, file, need)| {
            decision(identity(family, key, &fixture(file)), need, &library)
        })
        .collect();

    let outcome = command_outcome(i::InspectionRequest::InterpretHardware(InterpretHardware {
        store_path: StorePath(source.display().to_string()),
        destination_path: i::DestinationPath(destination.display().to_string()),
        hardware_writer: HardwareWriter::Released028,
        hardware_row_decision_vector: decisions,
    }));
    assert!(
        matches!(outcome, HardwareOutcome::Interpreted(_)),
        "{outcome:?}"
    );
    assert_eq!(std::fs::read(&source).unwrap(), before);
    assert!(destination.exists());
    let after = command_outcome(i::InspectionRequest::InspectHardware(InspectHardware {
        store_path: StorePath(destination.display().to_string()),
        hardware_writer: HardwareWriter::Released028,
    }));
    let HardwareOutcome::Inventoried(after) = after else {
        panic!("interpreted destination must be inventory-readable")
    };
    assert!(after.hardware_row_observation_vector.is_empty());
    assert_eq!(after.hardware_receipt_vector.len(), 2);
    let destination_db = redb::ReadOnlyDatabase::open(&destination).unwrap();
    let destination_tx = destination_db.begin_read().unwrap();
    let event = destination_tx
        .open_table(EVENT_LOG_TABLE)
        .unwrap()
        .get("untouched".to_owned())
        .unwrap()
        .unwrap();
    assert_eq!(event.value(), b"authority-and-history");
}

#[test]
fn distinct_named_library_bytes_are_retained_per_horizon_row() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("released.matrix");
    let destination = temp.path().join("interpreted.matrix");
    five_job_store(&source);
    let first = library_path(temp.path());
    let second = temp.path().join("second-library.datom");
    // A rules-only library is nonempty; it need not catalogue a model.
    let second_bytes = b"{ [] [ { [ Processor.Intel ] [ NeedsIntelMicrocode ] } ] }";
    std::fs::write(&second, second_bytes).unwrap();

    let mut decisions = all_rows()
        .into_iter()
        .filter(|(family, _, _, _)| family == &EmbeddedFamily::DeployJob)
        .map(|(family, key, file, need)| {
            decision(identity(family, key, &fixture(file)), need, &first)
        })
        .collect::<Vec<_>>();
    let HardwareResolution::WithLibrary(first_source) = &mut decisions[0].hardware_resolution
    else {
        panic!("701 requires a library")
    };
    first_source.hardware_library_name = HardwareLibraryName("first".into());
    let HardwareResolution::WithLibrary(second_source) = &mut decisions[1].hardware_resolution
    else {
        panic!("702 requires a library")
    };
    second_source.hardware_library_name = HardwareLibraryName("second".into());
    second_source.library_path = LibraryPath(second.display().to_string());
    second_source.library_sha256 = LibrarySha256(digest(second_bytes));

    let outcome = command_outcome(i::InspectionRequest::InterpretHardware(InterpretHardware {
        store_path: StorePath(source.display().to_string()),
        destination_path: i::DestinationPath(destination.display().to_string()),
        hardware_writer: HardwareWriter::Released028,
        hardware_row_decision_vector: decisions,
    }));
    let HardwareOutcome::Interpreted(inventory) = outcome else {
        panic!("distinct libraries should interpret: {outcome:?}")
    };
    let mut names = inventory
        .hardware_receipt_vector
        .iter()
        .map(|receipt| receipt.hardware_library_name.0.as_str())
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(names, ["first", "second"]);
    assert_ne!(
        inventory.hardware_receipt_vector[0].library_sha256,
        inventory.hardware_receipt_vector[1].library_sha256
    );
}

#[test]
fn missing_duplicate_extra_and_changed_decisions_refuse_without_destination_or_clobber() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("released.matrix");
    let destination = temp.path().join("interpreted.matrix");
    five_job_store(&source);
    let library = library_path(temp.path());
    let before = std::fs::read(&source).unwrap();
    let rows = all_rows()
        .into_iter()
        .filter(|(family, _, _, _)| family == &EmbeddedFamily::DeployJob)
        .collect::<Vec<_>>();
    let complete = || {
        rows.iter()
            .map(|(family, key, file, need)| {
                decision(
                    identity(family.clone(), key, &fixture(file)),
                    need.clone(),
                    &library,
                )
            })
            .collect::<Vec<_>>()
    };
    for decisions in [
        complete()[..complete().len() - 1].to_vec(),
        {
            let mut d = complete();
            d.push(d[0].clone());
            d
        },
        {
            let mut d = complete();
            d.push(decision(
                identity(EmbeddedFamily::DeployJob, "999", b"extra"),
                HardwareNeed::NoHorizon,
                &library,
            ));
            d
        },
        {
            let mut d = complete();
            d[0].hardware_row_identity.archive_sha256 = ArchiveSha256("00".repeat(32));
            d
        },
    ] {
        let _ = std::fs::remove_file(&destination);
        let outcome = command_outcome(i::InspectionRequest::InterpretHardware(InterpretHardware {
            store_path: StorePath(source.display().to_string()),
            destination_path: i::DestinationPath(destination.display().to_string()),
            hardware_writer: HardwareWriter::Released028,
            hardware_row_decision_vector: decisions,
        }));
        assert!(
            matches!(outcome, HardwareOutcome::Refused(_)),
            "{outcome:?}"
        );
        assert!(!destination.exists());
        assert_eq!(std::fs::read(&source).unwrap(), before);
    }
}

#[test]
fn changed_source_bytes_and_bad_library_facts_refuse_without_writing() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("released.matrix");
    let destination = temp.path().join("interpreted.matrix");
    five_job_store(&source);
    let library = library_path(temp.path());
    let before = std::fs::read(&source).unwrap();
    let rows = all_rows()
        .into_iter()
        .filter(|(family, _, _, _)| family == &EmbeddedFamily::DeployJob)
        .collect::<Vec<_>>();
    let complete = || {
        rows.iter()
            .map(|(family, key, file, need)| {
                decision(
                    identity(family.clone(), key, &fixture(file)),
                    need.clone(),
                    &library,
                )
            })
            .collect::<Vec<_>>()
    };

    // The key remains 701 but the whole archive is a different captured row.
    // A key-only claim must not reinterpret this changed source.
    {
        let database = Database::open(&source).unwrap();
        let transaction = database.begin_write().unwrap();
        let changed = fixture("deploy-home");
        transaction
            .open_table(JOB_TABLE)
            .unwrap()
            .insert("701".to_owned(), changed.as_slice())
            .unwrap();
        transaction.commit().unwrap();
    }
    let outcome = command_outcome(i::InspectionRequest::InterpretHardware(InterpretHardware {
        store_path: StorePath(source.display().to_string()),
        destination_path: i::DestinationPath(destination.display().to_string()),
        hardware_writer: HardwareWriter::Released028,
        hardware_row_decision_vector: complete(),
    }));
    assert!(
        matches!(outcome, HardwareOutcome::Refused(_)),
        "{outcome:?}"
    );
    assert!(!destination.exists());
    assert_ne!(std::fs::read(&source).unwrap(), before);

    // Each malformed library fact is rejected before the destination is
    // named.  Use a fresh cold source for each attempt; a released redb file
    // is an immutable rehearsal input, not a fixture to reopen for writing.
    let malformed = [
        ("", library.display().to_string(), library_digest()),
        (
            "chosen",
            temp.path().join("missing.datom").display().to_string(),
            library_digest(),
        ),
        ("chosen", library.display().to_string(), "00".repeat(32)),
    ];
    for (index, (name, path, hash)) in malformed.into_iter().enumerate() {
        let attempt_source = temp
            .path()
            .join(format!("released-malformed-{index}.matrix"));
        five_job_store(&attempt_source);
        let attempt_before = std::fs::read(&attempt_source).unwrap();
        let mut decisions = complete();
        let HardwareResolution::WithLibrary(library_source) = &mut decisions[0].hardware_resolution
        else {
            panic!("the first row needs a library")
        };
        library_source.hardware_library_name = HardwareLibraryName(name.into());
        library_source.library_path = LibraryPath(path);
        library_source.library_sha256 = LibrarySha256(hash);
        let _ = std::fs::remove_file(&destination);
        let outcome = command_outcome(i::InspectionRequest::InterpretHardware(InterpretHardware {
            store_path: StorePath(attempt_source.display().to_string()),
            destination_path: i::DestinationPath(destination.display().to_string()),
            hardware_writer: HardwareWriter::Released028,
            hardware_row_decision_vector: decisions,
        }));
        assert!(
            matches!(outcome, HardwareOutcome::Refused(_)),
            "{outcome:?}"
        );
        assert!(!destination.exists());
        assert_eq!(std::fs::read(&attempt_source).unwrap(), attempt_before);
    }
}

#[test]
fn an_unresolvable_definition_or_library_refuses_the_exact_row_before_publication() {
    let valid = include_bytes!("fixtures/whole024/deploy-host.rkyv").as_slice();
    let invalid = include_bytes!("fixtures/whole024/deploy-host-unknown-peer.rkyv").as_slice();
    let chosen = include_str!("fixtures/whole024/chosen.datom");
    let model = "{ all-x86-64 X86_64 None GenericX86 None }";
    let repeated = chosen.replace(model, &format!("{model} {model}"));
    assert_ne!(chosen, repeated);
    for (archive, policy, expected) in [
        (valid, repeated.as_str(), Some("more than one identity")),
        (invalid, chosen, Some("forge")),
        (valid, "{ [] [] }", None),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("stopped.matrix");
        let destination = dir.path().join("successor.matrix");
        let library = dir.path().join("operator.datom");
        let family = EmbeddedFamily::DeployJob;
        released_store(&source, &[(family.clone(), "701", archive)]);
        let before = std::fs::read(&source).unwrap();
        std::fs::write(&library, policy).unwrap();
        let id = identity(family, "701", archive);
        let report = command_outcome(i::InspectionRequest::InterpretHardware(InterpretHardware {
            store_path: StorePath(source.display().to_string()),
            destination_path: i::DestinationPath(destination.display().to_string()),
            hardware_writer: HardwareWriter::Released028,
            hardware_row_decision_vector: vec![decision_named(
                id.clone(),
                HardwareNeed::LibraryRequired,
                &library,
                "operator",
                digest(policy.as_bytes()),
            )],
        }));
        match (expected, report) {
            (
                Some(detail),
                HardwareOutcome::Refused(HardwareRefusal::UnresolvableHorizon(failure)),
            ) => {
                assert_eq!(id, failure.hardware_row_identity);
                assert!(failure.resolution_detail.0.contains(detail), "{failure:?}");
            }
            (None, HardwareOutcome::Refused(HardwareRefusal::InvalidLibrary(row))) => {
                assert_eq!(row, id)
            }
            (expected, outcome) => panic!("expected {expected:?}; got {outcome:?}"),
        }
        assert_eq!(std::fs::read(source).unwrap(), before);
        assert!(!destination.exists());
    }
}

#[test]
fn an_existing_destination_is_never_clobbered() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("released.matrix");
    let destination = temp.path().join("interpreted.matrix");
    five_job_store(&source);
    std::fs::write(&destination, b"sentinel").unwrap();
    let outcome = command_outcome(i::InspectionRequest::InterpretHardware(InterpretHardware {
        store_path: StorePath(source.display().to_string()),
        destination_path: i::DestinationPath(destination.display().to_string()),
        hardware_writer: HardwareWriter::Released028,
        hardware_row_decision_vector: vec![],
    }));
    assert!(matches!(outcome, HardwareOutcome::Refused(_)));
    assert_eq!(std::fs::read(destination).unwrap(), b"sentinel");
}
