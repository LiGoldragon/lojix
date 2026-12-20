//! Translate the launcher environment into the Nexus startup data.

use datom_codec::{Actualizing as _, Potential};
use lojix::daemon::{
    Daemon, DaemonStartup, FromStartup as _, Runnable as _, ServiceManagerNotice,
    ServiceManagerNotifying as _,
};
use lojix::exchange::{FrameProgressDeadline, FrameProgressTiming as _};
use lojix::{Budgeted as _, Error, Ingress, StartupDirectoryBases, ingress::StoreStartup};

fn main() {
    if let Err(error) = DaemonStartup::from_launcher()
        .and_then(Daemon::from_startup)
        .and_then(Daemon::run)
    {
        eprintln!("lojix-nexus: {error}");
        std::process::exit(2);
    }
}

trait LauncherInput: Sized {
    fn from_launcher() -> lojix::Result<Self>;
}

impl LauncherInput for DaemonStartup {
    fn from_launcher() -> lojix::Result<Self> {
        if std::env::args_os().nth(1).is_some() {
            return Err(Error::UnexpectedNexusArguments);
        }
        let bases = StartupDirectoryBases {
            runtime: std::env::var_os("XDG_RUNTIME_DIR").map(Into::into),
            state: std::env::var_os("XDG_STATE_HOME").map(Into::into),
        };
        let readiness = std::env::var_os("NOTIFY_SOCKET").map(ServiceManagerNotice::new);
        let launcher_store = include_str!("../data/store-startup-environment").trim_ascii_end();
        let store = std::env::var_os(launcher_store)
            .map(|value| {
                let text = value.into_string().map_err(|value| {
                    Error::DatomRequestText(format!("{launcher_store}: {value:?}"))
                })?;
                Potential::<StoreStartup>::from(text)
                    .actualize(&mut Ingress::budget())
                    .map_err(|fault| {
                        Error::DatomRequestText(format!("{launcher_store}: {fault:?}"))
                    })
            })
            .transpose()?;
        Ok(Self {
            directories: bases.into(),
            frame_progress_deadline: FrameProgressDeadline::from_launcher()?,
            readiness,
            store,
        })
    }
}
