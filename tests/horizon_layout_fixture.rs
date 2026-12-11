//! A v5 store whose one in-flight deploy-job row carries a `HorizonDefinition`
//! archived in the Horizon 0.12 layout.
//!
//! `fixtures/stores/lojix-v5-horizon-0.12-deploy-job.memory` was written once by this
//! crate at horizon-rs `ee8d6f8` (the Horizon 0.12 layout Lojix 7.0.0 carries):
//! a Horizon-mode `Deploy.Host` of `node-1` in cluster `alpha` was admitted
//! through `SchemaRuntime::submit_deploy` and the store was closed with the
//! row still in flight under key `1` — the shape the live Nexus holds while it
//! deploys its own host. The file is not regenerated: after the Horizon bump,
//! regenerating it would write the new layout and prove nothing.
//!
//! The row is not positively identified, so the 0.28 open refuses before
//! quarantine or configuration seeding and leaves the fixture untouched.

use lojix::DurableStore as _;
use lojix::Store;
use lojix::inspection::{
    InspectedTables as _, StoreInspecting as _, StoreInspector, TableInspectionStatus,
};
use tempfile::TempDir;

const FIXTURE: &[u8] = lojix_fixtures::HORIZON_0_12_STORE;

#[test]
fn a_horizon_0_12_deploy_job_is_not_read_under_the_current_layout() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    std::fs::write(&path, FIXTURE).expect("copy fixture store");

    let before = StoreInspector { path: path.clone() }.inspect();
    for name in ["deploy-job", "nexus-configuration"] {
        assert_eq!(
            before.table_named(name).unwrap().status,
            TableInspectionStatus::OtherFormat { row_count: 1 }
        );
    }

    let error = Store::open(&path).expect_err("ambiguous fixture");
    assert!(matches!(
        error,
        lojix::Error::HardwareInterpretation(
            lojix::ingress::HardwareRefusal::Requires028Interpreter
        )
    ));
    assert_eq!(std::fs::read(&path).expect("read fixture"), FIXTURE);
}
