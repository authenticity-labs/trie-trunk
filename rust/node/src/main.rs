mod serve;
mod serve_env;

use std::io::{self, IsTerminal};
use trunk_node::Result;

const USAGE: &str = "Usage: trunk COMMAND [OPTIONS]
  install DIRECTORY NAME [--storage pack|browse]
  inspect DIRECTORY
  serve --help
  definitions register|draft|promote --help
  seeds load|test --help
  beds query --help
  time query --help
  search --help
  candidate SOURCE_BYTE_LENGTH
  ports inspect FILE|- [--profile FILE]
  ports review FILE|- [--rx]
  ports sample|import --help
  ports status|cancel TOKEN --dir DIRECTORY|--socket SOCKET";

fn run() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if matches!(args.as_slice(), [flag] if flag == "--help" || flag == "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(USAGE.into());
    }
    if args.first().is_some_and(|command| command == "serve") {
        return serve::run(&args[1..]);
    }
    trunk_node::command::run(
        &args,
        io::stdin().lock(),
        &mut io::stdout().lock(),
        &mut io::stderr().lock(),
        io::stdout().is_terminal(),
    )
}

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
