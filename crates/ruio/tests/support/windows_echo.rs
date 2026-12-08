//! A child that copies the tests' printable CRLF lines through pipes.

use ruio::process::Command;

pub(crate) fn command() -> Command {
    if let Some(exe) = std::env::var_os("RUIO_TEST_ECHO") {
        return Command::new(exe);
    }
    let mut command = Command::new("findstr");
    command.arg("^");
    command
}
