use super::*;
use crate::horizon_upgrade::{ApplyingInterpretation, EmbeddedFamily};
use crate::ingress::{
    DestinationPath, InterpretHorizon, OriginalArchive, ReplacementArchive, RowInterpretation,
    RowResolution, StorePath, StoredKey,
};

fn request_row(
    source: &std::path::Path,
    destination: &std::path::Path,
    family: EmbeddedFamily,
    key: &str,
    archive: &std::path::Path,
    resolution: RowResolution,
) -> InterpretHorizon {
    InterpretHorizon {
        store_path: StorePath(source.display().to_string()),
        destination_path: DestinationPath(destination.display().to_string()),
        row_interpretation_vector: vec![RowInterpretation {
            embedded_family: family,
            stored_key: StoredKey(key.into()),
            original_archive: OriginalArchive(archive.display().to_string()),
            row_resolution: resolution,
        }],
    }
}

fn request(
    source: &std::path::Path,
    destination: &std::path::Path,
    archive: &std::path::Path,
    resolution: RowResolution,
) -> InterpretHorizon {
    InterpretHorizon {
        store_path: StorePath(source.display().to_string()),
        destination_path: DestinationPath(destination.display().to_string()),
        row_interpretation_vector: vec![RowInterpretation {
            embedded_family: EmbeddedFamily::DeployJob,
            stored_key: StoredKey("703".into()),
            original_archive: OriginalArchive(archive.display().to_string()),
            row_resolution: resolution,
        }],
    }
}

#[test]
fn identified_receipt_copies_to_new_destination_and_never_mutates_source() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let destination = dir.path().join("destination");
    let original = dir.path().join("original.rkyv");
    let bytes = fixture("deploy-no-submission");
    write_predecessor(&source, &[(EmbeddedFamily::DeployJob, "703", &bytes)]);
    std::fs::write(&original, &bytes).unwrap();
    let before = std::fs::read(&source).unwrap();
    let outcome = request(
        &source,
        &destination,
        &original,
        RowResolution::IdentifiedWriter021,
    )
    .apply()
    .unwrap();
    assert!(matches!(
        outcome,
        crate::ingress::InterpretationOutcome::NoInterpretationRequired
    ));
    assert_eq!(std::fs::read(&source).unwrap(), before);
    assert!(destination.exists());
    let carried = raw(&destination, EmbeddedFamily::DeployJob.table(), "703").unwrap();
    let job = rkyv::from_bytes::<DeployJob, rkyv::rancor::Error>(&carried).unwrap();
    assert_eq!(job, expected_jobs(expected_horizon())[2].1);
}

#[test]
fn wrong_original_or_key_fails_without_destination_or_source_change() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let destination = dir.path().join("destination");
    let original = dir.path().join("original.rkyv");
    let wrong = dir.path().join("wrong.rkyv");
    let bytes = fixture("deploy-no-submission");
    write_predecessor(&source, &[(EmbeddedFamily::DeployJob, "703", &bytes)]);
    std::fs::write(&original, &bytes).unwrap();
    std::fs::write(&wrong, b"not-the-row").unwrap();
    let before = std::fs::read(&source).unwrap();
    assert!(
        request(
            &source,
            &destination,
            &wrong,
            RowResolution::IdentifiedWriter021
        )
        .apply()
        .is_err()
    );
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn existing_destination_is_not_clobbered() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let destination = dir.path().join("destination");
    let original = dir.path().join("original.rkyv");
    let bytes = fixture("deploy-no-submission");
    write_predecessor(&source, &[(EmbeddedFamily::DeployJob, "703", &bytes)]);
    std::fs::write(&original, &bytes).unwrap();
    std::fs::write(&destination, b"sentinel").unwrap();
    let before = std::fs::read(&source).unwrap();
    assert!(
        request(
            &source,
            &destination,
            &original,
            RowResolution::IdentifiedWriter021
        )
        .apply()
        .is_err()
    );
    assert_eq!(std::fs::read(&destination).unwrap(), b"sentinel");
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn replacement_archive_is_independent_input() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let destination = dir.path().join("destination");
    let original = dir.path().join("original.rkyv");
    let replacement = dir.path().join("replacement.rkyv");
    let bytes = fixture("deploy-no-submission");
    write_predecessor(&source, &[(EmbeddedFamily::DeployJob, "703", &bytes)]);
    std::fs::write(&original, &bytes).unwrap();
    std::fs::write(&replacement, b"genuine replacement bytes").unwrap();
    let before = std::fs::read(&source).unwrap();
    assert!(
        request(
            &source,
            &destination,
            &original,
            RowResolution::Interpreted(ReplacementArchive(replacement.display().to_string()))
        )
        .apply()
        .is_err()
    );
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn independently_interpreted_configuration_preserves_authority_and_a_parked_job_can_be_restored() {
    use crate::ingress::InspectionRequest;
    use crate::{LojixNexusConfigurable as _, OfflineCommand as _};
    let dir = tempfile::tempdir().unwrap();
    let work = |name: &str| dir.path().join(name);
    let source = work("source.matrix");
    let intermediate = work("interpreted-config.matrix");
    let destination = work("finished.matrix");
    let config_artifact = work("original-config");
    let replacement = work("new-config");
    let original_job = work("original-job");
    let job = fixture("deploy-no-submission");
    let prior_config = b"other writer; independently interpreted, not a writer-021 value";
    let config = NexusConfigurationRecord {
        state: crate::NexusConfigurationState {
            desired_configuration: crate::NexusConfiguration::built_in(),
            meta_configure_occurred: true,
        },
    };
    std::fs::write(
        &replacement,
        rkyv::to_bytes::<rkyv::rancor::Error>(&config).unwrap(),
    )
    .unwrap();
    std::fs::write(&config_artifact, prior_config).unwrap();
    std::fs::write(&original_job, &job).unwrap();
    write_predecessor(
        &source,
        &[
            (EmbeddedFamily::DeployJob, "703", &job),
            (EmbeddedFamily::NexusConfiguration, "desired", prior_config),
        ],
    );
    let original = std::fs::read(&source).unwrap();
    let command = format!(
        "InterpretHorizon.{{ {} {} [ {{ NexusConfiguration desired {} Interpreted.{} }} ] }}",
        source.display(),
        intermediate.display(),
        config_artifact.display(),
        replacement.display()
    );
    let reply = InspectionRequest::from_arguments([command.into()])
        .unwrap()
        .run()
        .unwrap();
    assert!(
        reply.contains("InterpretationRequired") && reply.contains("703"),
        "{reply}"
    );
    assert_eq!(std::fs::read(&source).unwrap(), original);
    let first = Store::open(&intermediate).unwrap();
    assert_eq!(first.nexus_configuration_state().unwrap(), config.state);
    assert!(first.deploy_jobs().unwrap().is_empty());
    drop(first);
    let before = std::fs::read(&intermediate).unwrap();
    let decision = request(
        &intermediate,
        &destination,
        &original_job,
        RowResolution::IdentifiedWriter021,
    );
    assert_eq!(
        decision.apply().unwrap(),
        crate::ingress::InterpretationOutcome::NoInterpretationRequired
    );
    assert_eq!(std::fs::read(&intermediate).unwrap(), before);
    let finished = Store::open(&destination).unwrap();
    let restored_job = expected_jobs(expected_horizon())[2].1.clone();
    assert_eq!(finished.nexus_configuration_state().unwrap(), config.state);
    assert_eq!(
        finished.deploy_jobs().unwrap(),
        std::slice::from_ref(&restored_job)
    );
    assert!(finished.records::<UncarriedArchive>().unwrap().is_empty());
    drop(finished);
    // A still-retained row must not replace a new active use of the old key.
    let first = Store::open(&intermediate).unwrap();
    first
        .database
        .assert(matrix_engine::Assertion::new(
            first.directory.deploy_jobs,
            restored_job,
        ))
        .unwrap();
    drop(first);
    let conflict = work("conflict.matrix");
    let rejected = request(
        &intermediate,
        &conflict,
        &original_job,
        RowResolution::IdentifiedWriter021,
    )
    .apply();
    assert!(matches!(
        rejected,
        Err(Error::RowDecision(
            crate::horizon_upgrade::RowDecisionFailure::Occupied(_)
        ))
    ));
    assert!(!conflict.exists());
}

#[test]
fn a_receipt_for_the_wrong_family_cannot_resolve_a_job() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let destination = dir.path().join("destination");
    let original = dir.path().join("original.rkyv");
    let bytes = fixture("deploy-no-submission");
    write_predecessor(&source, &[(EmbeddedFamily::DeployJob, "703", &bytes)]);
    std::fs::write(&original, &bytes).unwrap();
    assert!(
        request_row(
            &source,
            &destination,
            EmbeddedFamily::NexusConfiguration,
            "703",
            &original,
            RowResolution::IdentifiedWriter021
        )
        .apply()
        .is_err()
    );
    std::fs::write(&destination, b"occupied").unwrap();
    assert!(
        request_row(
            &source,
            &destination,
            EmbeddedFamily::DeployJob,
            "703",
            &original,
            RowResolution::IdentifiedWriter021
        )
        .apply()
        .is_err()
    );
}
