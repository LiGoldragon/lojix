//! Translate the launcher environment into the Nexus startup data.

use lojix::StartupDirectoryBases;
use lojix::daemon::{
    Daemon, DaemonStartup, FromStartup as _, Runnable as _, ServiceManagerNotice,
    ServiceManagerNotifying as _,
};

fn main() {
    let served = if std::env::args_os().nth(1).is_some() {
        Err(lojix::Error::UnexpectedNexusArguments)
    } else {
        let bases = StartupDirectoryBases {
            runtime: std::env::var_os("XDG_RUNTIME_DIR").map(Into::into),
            state: std::env::var_os("XDG_STATE_HOME").map(Into::into),
        };
        let readiness = std::env::var_os("NOTIFY_SOCKET").map(ServiceManagerNotice::new);
        Daemon::from_startup(DaemonStartup {
            directories: bases.into(),
            readiness,
        })
        .and_then(Daemon::run)
    };
    if let Err(error) = served {
        eprintln!("lojix-nexus: {error}");
        std::process::exit(2);
    }
}
