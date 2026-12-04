use clap::Parser;
use std::{ffi::OsString, io::Write};
use vigil::hooks::{Provider, Slot, launch};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    provider: Provider,
    #[arg(long)]
    slot: Slot,
    #[arg(long, default_value = "vigil")]
    vigil: OsString,
}

fn main() {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("cannot start the hook launcher");
    let output = runtime.block_on(launch(args.provider, args.slot, &args.vigil));
    let _ = std::io::stdout().write_all(output.as_bytes());
    runtime.shutdown_background();
}
