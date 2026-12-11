//! A frozen v5 store written by Lojix 0.10.9 with its deployed Horizon 0.17.2
//! dependency (`4d206ff`). The one in-flight deploy job embeds a complete
//! `HorizonDefinition` containing a payload-bearing `TailnetController`
//! capability. The fixture is immutable old-writer evidence for additive
//! Horizon capability releases.

use lojix::DurableStore as _;
use lojix::Store;
use tempfile::TempDir;

const FIXTURE: &[u8] = include_bytes!("fixtures/lojix-v5-horizon-0.17-deploy-job.memory");

#[test]
fn a_horizon_0_17_deploy_job_stays_uninterpreted_without_a_receipt() {
    let directory = TempDir::new().expect("tempdir");
    let memory_path = directory.path().join("lojix.memory");
    std::fs::write(&memory_path, FIXTURE).expect("copy frozen old-writer store");
    let path = directory.path().join("lojix.matrix");

    let error = Store::open(&path).expect_err("ambiguous old store");
    assert!(matches!(
        error,
        lojix::Error::HardwareInterpretation(
            lojix::ingress::HardwareRefusal::Requires028Interpreter
        )
    ));
    assert_eq!(std::fs::read(&memory_path).expect("read fixture"), FIXTURE);
    assert!(!path.exists(), "refusal creates no converted sibling");
}
