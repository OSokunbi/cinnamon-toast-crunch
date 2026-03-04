use argh::FromArgs;

mod crunch;
mod toast;

/// cinnamon — MapReduce coordinator and worker
#[derive(FromArgs)]
struct Args {
    #[argh(subcommand)]
    command: SubCommand,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum SubCommand {
    Toast(ToastArgs),
    Crunch(CrunchArgs),
}

/// start a coordinator that assigns tasks to workers
#[derive(FromArgs)]
#[argh(subcommand, name = "toast")]
struct ToastArgs {
    /// address to listen on (e.g. 0.0.0.0:7878)
    #[argh(option)]
    addr: String,
    /// number of reduce buckets
    #[argh(option)]
    n_reduce: usize,
    /// task timeout in seconds
    #[argh(option)]
    timeout: u64,
    /// directory to write output files to
    #[argh(option)]
    output_dir: String,
    /// path to the mapper executable
    #[argh(option)]
    mapper: String,
    /// path to the reducer executable
    #[argh(option)]
    reducer: String,
    /// split files into chunks of approximately this size in bytes (e.g. 67108864 for 64MB)
    #[argh(option)]
    chunk_size: Option<usize>,
    /// input files or directories to process
    #[argh(positional)]
    files: Vec<String>,
}

/// start a worker that connects to a coordinator
#[derive(FromArgs)]
#[argh(subcommand, name = "crunch")]
struct CrunchArgs {
    /// address of the coordinator (e.g. 127.0.0.1:7878)
    #[argh(option)]
    addr: String,
}

#[tokio::main]
async fn main() {
    let args: Args = argh::from_env();

    match args.command {
        SubCommand::Toast(t) => {
            toast::run(
                t.addr,
                t.n_reduce,
                t.timeout,
                t.output_dir,
                t.mapper,
                t.reducer,
                t.chunk_size,
                t.files,
            )
            .await
        }
        SubCommand::Crunch(c) => crunch::run(c.addr).await,
    }
}
