//! Command-line client.
//!
//! ```text
//! raftkv --cluster 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 put greeting hello
//! raftkv --cluster ... get greeting
//! raftkv --cluster ... append log "line;"
//! raftkv --cluster ... cas greeting hello hi      # use - for "absent"
//! raftkv --cluster ... delete greeting
//! raftkv --cluster ... status
//! raftkv --cluster ... bench 1000
//! ```

use raftkv::kv::{Op, Reply};
use raftkv::net::{parse_cluster, Client};
use std::process::ExitCode;
use std::time::Instant;

fn usage() -> ! {
    eprintln!(
        "usage: raftkv --cluster ID=HOST:PORT,... <command>\n\
         commands:\n\
         \x20 get KEY | put KEY VALUE | append KEY VALUE | delete KEY\n\
         \x20 cas KEY EXPECTED NEW     (- means absent)\n\
         \x20 status                   (every node's role, term and indexes)\n\
         \x20 bench N                  (N sequential puts, reports latency)"
    );
    std::process::exit(2)
}

fn opt(s: &str) -> Option<Vec<u8>> {
    (s != "-").then(|| s.as_bytes().to_vec())
}

fn show(v: &Option<Vec<u8>>) -> String {
    match v {
        None => "(nil)".into(),
        Some(v) => String::from_utf8_lossy(v).into_owned(),
    }
}

fn main() -> ExitCode {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 3 || args[0] != "--cluster" {
        usage();
    }
    let cluster = parse_cluster(&args[1]).unwrap_or_else(|e| {
        eprintln!("{e}");
        usage()
    });
    let rest = args.split_off(2);
    let ids: Vec<u64> = cluster.keys().copied().collect();
    let mut c = Client::new(cluster);
    let a = |i: usize| rest.get(i).map(String::as_str).unwrap_or_else(|| usage());
    let result = match a(0) {
        "get" => c.get(a(1).as_bytes()).map(|v| println!("{}", show(&v))),
        "put" => c
            .put(a(1).as_bytes(), a(2).as_bytes())
            .map(|_| println!("OK")),
        "append" => c
            .write(Op::Append {
                key: a(1).into(),
                value: a(2).into(),
            })
            .map(|_| println!("OK")),
        "delete" => c
            .write(Op::Delete { key: a(1).into() })
            .map(|_| println!("OK")),
        "cas" => c
            .write(Op::Cas {
                key: a(1).into(),
                expected: opt(a(2)),
                new: opt(a(3)),
            })
            .map(|r| match r {
                Reply::Cas { ok: true, .. } => println!("OK"),
                Reply::Cas { ok: false, current } => {
                    println!("FAILED (current: {})", show(&current))
                }
                other => println!("{other:?}"),
            }),
        "status" => {
            for id in ids {
                match c.status(id) {
                    Ok(s) => println!(
                        "node {id}: {:?} term {} leader {:?} commit {} applied {} last {} snapshot {}",
                        s.role, s.term, s.leader, s.commit, s.applied, s.last_index, s.snapshot_index
                    ),
                    Err(e) => println!("node {id}: {e}"),
                }
            }
            Ok(())
        }
        "bench" => {
            let n: usize = a(1).parse().unwrap_or_else(|_| usage());
            let mut lat = Vec::with_capacity(n);
            let start = Instant::now();
            let mut res = Ok(());
            for i in 0..n {
                let t = Instant::now();
                if let Err(e) = c.put(
                    format!("bench{}", i % 100).as_bytes(),
                    i.to_string().as_bytes(),
                ) {
                    res = Err(e);
                    break;
                }
                lat.push(t.elapsed());
            }
            lat.sort();
            if !lat.is_empty() {
                let p = |q: f64| lat[((lat.len() - 1) as f64 * q) as usize];
                println!(
                    "{} puts in {:.2?} ({:.0}/s); latency p50 {:.2?} p99 {:.2?} max {:.2?}",
                    lat.len(),
                    start.elapsed(),
                    lat.len() as f64 / start.elapsed().as_secs_f64(),
                    p(0.5),
                    p(0.99),
                    lat[lat.len() - 1]
                );
            }
            res
        }
        _ => usage(),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
