#[cfg(test)]
mod capture_029_target_tools {
    use super::*;
    use std::path::PathBuf;

    /// Opens a new store with the released writer, sets two of the three
    /// tools through the released owner path, leaves systemd-run unset, and
    /// drops the store so its file is whole.
    #[test]
    fn mixed_target_tools_store() {
        let path = PathBuf::from(std::env::var_os("STORE_PATH").unwrap());
        assert!(!path.exists());
        let store = Store::open(&path).unwrap();
        store
            .set_target_tool(TargetToolSetting::Loginctl(
                meta_signal_lojix::LoginctlPath("/tools/with None and spaces/loginctl".into()),
            ))
            .unwrap();
        let tools = store
            .set_target_tool(TargetToolSetting::Bash(meta_signal_lojix::BashPath(
                "/tools/δ's bash".into(),
            )))
            .unwrap();
        assert_eq!(
            tools.loginctl_path_option.as_ref().unwrap().0,
            "/tools/with None and spaces/loginctl"
        );
        assert!(tools.systemd_run_path_option.is_none());
        assert_eq!(
            tools.bash_path_option.as_ref().unwrap().0,
            "/tools/δ's bash"
        );
        drop(store);
    }
}
