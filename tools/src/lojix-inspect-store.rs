//! Offline store inspection and interpretation. The input is never replaced.

use lojix::OfflineCommand as _;
use lojix::inspection::StoreInspectionCommand;

fn main() {
    match StoreInspectionCommand::from_environment().and_then(|command| command.run()) {
        Ok(report) => print!("{report}"),
        Err(lojix::Error::InterpretationRequired(required)) => {
            eprintln!("{required}");
            std::process::exit(2);
        }
        Err(error) => {
            eprintln!("(CliRejected [{error}])");
            std::process::exit(2);
        }
    }
}
