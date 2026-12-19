//! Run one raftkv node.
//!
//! ```text
//! raftkv-server --id 1 --cluster 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 --data ./data1
//! ```

use raftkv::net::{parse_cluster, run_server, ServerOptions};
use std::process::ExitCode;
use std::time::Duration;

fn usage() -> ! {
    eprintln!(
        "usage: raftkv-server --id N --cluster ID=HOST:PORT,... --data DIR \
         [--tick-ms 10] [--snapshot-every 10000]"
    );
    std::process::exit(2)
}

fn main() -> ExitCode {
    let mut id = None;
    let mut cluster = None;
    let mut data = None;
    let mut tick_ms = 10u64;
    let mut snapshot_every = 10_000u64;
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        let mut val = || it.next().unwrap_or_else(|| usage());
        match a.as_str() {
            "--id" => id = Some(val().parse().unwrap_or_else(|_| usage())),
            "--cluster" => {
                cluster = Some(parse_cluster(&val()).unwrap_or_else(|e| {
                    eprintln!("{e}");
                    usage()
                }))
            }
            "--data" => data = Some(val()),
            "--tick-ms" => tick_ms = val().parse().unwrap_or_else(|_| usage()),
            "--snapshot-every" => snapshot_every = val().parse().unwrap_or_else(|_| usage()),
            _ => usage(),
        }
    }
    let (Some(id), Some(cluster), Some(data)) = (id, cluster, data) else {
        usage()
    };
    let opts = ServerOptions {
        id,
        cluster,
        data_dir: data.into(),
        tick: Duration::from_millis(tick_ms),
        snapshot_threshold: snapshot_every,
    };
    match run_server(opts) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("raftkv-server: {e}");
            ExitCode::FAILURE
        }
    }
}
