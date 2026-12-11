#[cfg(test)]
mod released_store_witness {
    use super::*;
    use redb::ReadableDatabase as _;
    use std::path::Path;
    #[test]
    fn write_and_readback_cold_files() {
        let evidence = PathBuf::from(std::env::var_os("ROW_DIRECTORY").unwrap());
        let out = PathBuf::from(std::env::var_os("STORE_DIRECTORY").unwrap());
        let archive = |name: &str| std::fs::read(evidence.join(format!("{name}.rkyv"))).unwrap();
        let jobs = [
            "deploy-host",
            "deploy-home",
            "deploy-no-submission",
            "deploy-host-no-horizon",
            "deploy-home-no-horizon",
        ];
        for config in [
            "configuration-defaults-horizon",
            "configuration-open-horizon",
            "configuration-defaults-no-horizon",
            "configuration-no-defaults",
        ] {
            let path = out.join(format!("{config}.matrix"));
            assert!(!path.exists());
            let cfg: NexusConfigurationRecord =
                rkyv::from_bytes::<_, rkyv::rancor::Error>(&archive(config)).unwrap();
            let store = Store::open(&path).unwrap();
            store
                .database
                .mutate(Mutation::new(store.directory.nexus_configuration, cfg))
                .unwrap();
            // The last writer/test also contains a purely mechanical edge.
            let job_names: &[_] = if config == "configuration-no-defaults" {
                &jobs[2..]
            } else {
                &jobs
            };
            for name in job_names {
                let job: DeployJob =
                    rkyv::from_bytes::<_, rkyv::rancor::Error>(&archive(name)).unwrap();
                store
                    .database
                    .assert(Assertion::new(store.directory.deploy_jobs, job))
                    .unwrap();
            }
            assert_eq!(store.deploy_jobs().unwrap().len(), job_names.len());
            let sequence = store.commit_sequence().unwrap();
            let authority = store
                .nexus_configuration_state()
                .unwrap()
                .meta_configure_occurred;
            assert_eq!(authority, config != "configuration-open-horizon");
            drop(store);
            let db = redb::ReadOnlyDatabase::open(Path::new(&path)).unwrap();
            let read = db.begin_read().unwrap();
            let table = |s| {
                read.open_table(redb::TableDefinition::<String, &[u8]>::new(s))
                    .unwrap()
            };
            assert_eq!(
                table(NexusConfigurationRecord::TABLE)
                    .get("desired".to_owned())
                    .unwrap()
                    .unwrap()
                    .value(),
                archive(config)
            );
            let jobs_table = table(DeployJob::TABLE);
            for name in job_names {
                let i = jobs.iter().position(|x| x == name).unwrap();
                assert_eq!(
                    jobs_table
                        .get((701 + i).to_string())
                        .unwrap()
                        .unwrap()
                        .value(),
                    archive(name)
                );
            }
            use crate::horizon_upgrade::StoredFamily as _;
            for (table, expected) in [
                (DeployJob::TABLE, DeployJob::descriptor().family_identity()),
                (
                    NexusConfigurationRecord::TABLE,
                    NexusConfigurationRecord::descriptor().family_identity(),
                ),
            ] {
                assert_eq!(
                    read.registration(table).unwrap().unwrap().identity(),
                    &expected
                );
                println!("writer family {expected}");
            }
            println!(
                "cold file {config}: jobs={} closed={} sequence={sequence}",
                job_names.len(),
                authority
            );
        }
    }
}
