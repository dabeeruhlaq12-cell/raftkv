//! Run deterministic simulations.
//!
//! ```text
//! raftkv-sim --seeds 0..500            # sweep seeds, fail on the first bad one
//! raftkv-sim --seed 17 --trace         # replay one seed with a full event trace
//! raftkv-sim --bug no-session-dedup --seeds 0..200   # show a planted bug is caught
//! raftkv-sim --mutations --seeds 0..200              # the whole bug table
//! ```

use raftkv::raft::ReadMode;
use raftkv::sim::{self, Bug, Faults, SimConfig, SimResult};
use std::process::ExitCode;
use std::time::Instant;

struct Args {
    seeds: std::ops::Range<u64>,
    trace: bool,
    bug: Option<Bug>,
    mutations: bool,
    lease: bool,
    drift: Option<f64>,
    no_pause: bool,
    quiet: bool,
    keep_going: bool,
    chaos_secs: Option<u64>,
    jobs: usize,
}

fn usage() -> ! {
    eprintln!(
        "usage: raftkv-sim [--seed N | --seeds A..B] [--trace] [--bug NAME] [--mutations]\n\
         \x20                 [--lease] [--drift F] [--no-pause] [--chaos SECS] [--keep-going] [--quiet] [--jobs N]\n\
         bugs: {}",
        Bug::ALL.iter().map(|b| b.name()).collect::<Vec<_>>().join(", ")
    );
    std::process::exit(2)
}

fn parse() -> Args {
    let mut a = Args {
        seeds: 0..100,
        trace: false,
        bug: None,
        mutations: false,
        lease: false,
        drift: None,
        no_pause: false,
        quiet: false,
        keep_going: false,
        chaos_secs: None,
        jobs: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut val = || it.next().unwrap_or_else(|| usage());
        match arg.as_str() {
            "--seed" => {
                let s: u64 = val().parse().unwrap_or_else(|_| usage());
                a.seeds = s..s + 1;
            }
            "--seeds" => {
                let v = val();
                let (x, y) = v.split_once("..").unwrap_or_else(|| usage());
                a.seeds =
                    x.parse().unwrap_or_else(|_| usage())..y.parse().unwrap_or_else(|_| usage());
            }
            "--trace" => a.trace = true,
            "--bug" => a.bug = Some(Bug::parse(&val()).unwrap_or_else(|| usage())),
            "--mutations" => a.mutations = true,
            "--lease" => a.lease = true,
            "--drift" => a.drift = Some(val().parse().unwrap_or_else(|_| usage())),
            "--no-pause" => a.no_pause = true,
            "--chaos" => a.chaos_secs = Some(val().parse().unwrap_or_else(|_| usage())),
            "--quiet" => a.quiet = true,
            "--jobs" => a.jobs = val().parse().unwrap_or_else(|_| usage()),
            "--keep-going" => a.keep_going = true,
            _ => usage(),
        }
    }
    a
}

fn config(a: &Args, seed: u64, bug: Option<Bug>) -> SimConfig {
    let mut c = SimConfig::from_seed(seed);
    c.bug = bug;
    c.trace = a.trace;
    if a.lease {
        c.read_mode = ReadMode::Lease;
        c.read_path = raftkv::server::ReadPath::ReadIndex;
    }
    if let Some(d) = a.drift {
        c.faults.max_drift = d;
    }
    if a.no_pause {
        c.faults = Faults {
            pause: false,
            ..c.faults
        };
    }
    if let Some(s) = a.chaos_secs {
        c.chaos = s * 1_000_000;
    }
    c
}

fn describe(r: &SimResult) -> String {
    let s = &r.stats;
    format!(
        "{} ops ({} unknown), {} leaders, max term {}, {} crashes, {} partitions, {} pauses, \
         {} snapshot installs, {} msgs ({} dropped, {} dup), {:.1}s simulated",
        s.ops_ok,
        s.ops_unknown,
        s.leaders_elected,
        s.max_term,
        s.crashes,
        s.partitions,
        s.pauses,
        s.snapshots_installed,
        s.messages,
        s.dropped,
        s.duplicated,
        s.sim_time as f64 / 1e6
    )
}

/// Run `seeds` on `jobs` threads, calling `report` in seed order. `report`
/// returns false to stop early.
fn par_run(
    a: &Args,
    seeds: std::ops::Range<u64>,
    bug: Option<Bug>,
    mut report: impl FnMut(SimResult, String, f64) -> bool,
) {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::mpsc;
    let next = AtomicU64::new(seeds.start);
    let stop = AtomicBool::new(false);
    let (tx, rx) = mpsc::channel();
    std::thread::scope(|sc| {
        for _ in 0..a.jobs.max(1) {
            let tx = tx.clone();
            let (next, stop, seeds) = (&next, &stop, seeds.clone());
            sc.spawn(move || loop {
                let seed = next.fetch_add(1, Ordering::SeqCst);
                if seed >= seeds.end || stop.load(Ordering::SeqCst) {
                    return;
                }
                let t0 = Instant::now();
                let (r, trace) = sim::run(config(a, seed, bug));
                if tx
                    .send((seed, r, trace, t0.elapsed().as_secs_f64()))
                    .is_err()
                {
                    return;
                }
            });
        }
        drop(tx);
        let mut buf = std::collections::BTreeMap::new();
        let mut want = seeds.start;
        for (seed, r, trace, secs) in rx {
            buf.insert(seed, (r, trace, secs));
            while let Some((r, trace, secs)) = buf.remove(&want) {
                want += 1;
                if !stop.load(Ordering::SeqCst) && !report(r, trace, secs) {
                    stop.store(true, Ordering::SeqCst);
                }
            }
        }
    });
}

fn sweep(a: &Args) -> ExitCode {
    let start = Instant::now();
    let mut failed = Vec::new();
    let mut total_ops = 0;
    let mut ran = 0u64;
    par_run(a, a.seeds.clone(), a.bug, |r, trace, secs| {
        ran += 1;
        let seed = r.seed;
        if a.trace {
            print!("{trace}");
        }
        if secs > 5.0 {
            eprintln!(
                "seed {seed}: slow run ({secs:.1}s, {} check steps)",
                r.stats.check_steps
            );
        }
        total_ops += r.stats.ops_ok;
        match &r.failure {
            None => {
                if !a.quiet {
                    println!("seed {seed:>6}  ok    {}", describe(&r));
                }
                true
            }
            Some(f) => {
                println!("seed {seed:>6}  FAIL  {:?}: {}", f.kind, f.detail);
                failed.push(seed);
                a.keep_going
            }
        }
    });
    println!(
        "\n{} of {} seeds passed, {} client ops checked, {:.1}s",
        ran as usize - failed.len(),
        ran,
        total_ops,
        start.elapsed().as_secs_f64()
    );
    if failed.is_empty() {
        ExitCode::SUCCESS
    } else {
        println!("failing seeds: {failed:?}  (replay with --seed N --trace)");
        ExitCode::FAILURE
    }
}

/// Run every planted bug across the seed range and report detection.
fn mutations(a: &Args) -> ExitCode {
    println!("| planted bug | seeds run | caught | first failing seed | how it was caught |");
    println!("|---|---|---|---|---|");
    let mut all_caught = true;
    for bug in Bug::ALL {
        let mut caught = 0;
        let mut first: Option<(u64, String)> = None;
        let n = a.seeds.end - a.seeds.start;
        par_run(a, a.seeds.clone(), Some(bug), |r, _, _| {
            if let Some(f) = r.failure {
                caught += 1;
                if first.is_none() {
                    let short: String = f
                        .detail
                        .lines()
                        .next()
                        .unwrap_or("")
                        .chars()
                        .take(90)
                        .collect();
                    first = Some((r.seed, format!("{:?}: {short}", f.kind)));
                }
            }
            true
        });
        if bug.sim_catchable() {
            all_caught &= caught > 0;
        }
        let missed = if bug.sim_catchable() {
            "not caught"
        } else {
            "not expected here; caught by tests/raft_scenarios.rs"
        };
        let (fs, how) = first.unwrap_or((u64::MAX, missed.into()));
        let fs = if fs == u64::MAX {
            "-".to_string()
        } else {
            fs.to_string()
        };
        println!(
            "| `{}` | {n} | {caught} ({:.1}%) | {fs} | {how} |",
            bug.name(),
            100.0 * caught as f64 / n as f64
        );
    }
    if all_caught {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn main() -> ExitCode {
    let a = parse();
    // Failures are reported per seed; don't spray panic messages on stderr.
    std::panic::set_hook(Box::new(|_| {}));
    if a.mutations {
        mutations(&a)
    } else {
        sweep(&a)
    }
}
