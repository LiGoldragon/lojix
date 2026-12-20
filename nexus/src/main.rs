//! Decode the one startup datum supplied by the launcher.

use datom_codec::{Actualizing as _, Potential};
use lojix::daemon::{Daemon, DaemonStartup, FromStartup as _, Runnable as _};
use lojix::exchange::{FrameProgressDeadline, FrameProgressTiming as _};
use lojix::{Budgeted as _, Error, Ingress, ingress::NexusStartup};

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
        let mut arguments = std::env::args_os().skip(1);
        let startup = arguments.next().ok_or(Error::ExpectedSingleArgument)?;
        if arguments.next().is_some() {
            return Err(Error::ExpectedSingleArgument);
        }
        let text = startup
            .into_string()
            .map_err(|_| Error::InlineDatomRequired)?;
        let startup = Potential::<NexusStartup>::from(text)
            .actualize(&mut Ingress::budget())
            .map_err(|fault| Error::DatomRequestText(format!("{fault:?}")))?;
        Ok(Self {
            directories: startup.nexus_directories.try_into()?,
            frame_progress_deadline: FrameProgressDeadline::from_startup(startup.exchange_startup)?,
            readiness: startup.readiness_endpoint_option,
            store: startup.store_startup_option,
        })
    }
}
