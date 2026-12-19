//! End-to-end: three real `raftkv-server` processes over TCP with on-disk
//! storage. Kill the leader, keep writing, restart it, check it catches up.

use raftkv::kv::{Op, Reply};
use raftkv::net::{parse_cluster, Client};
use raftkv::types::Role;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Proc(Child);
impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(id: u64, cluster: &str, dir: &std::path::Path) -> Proc {
    Proc(
        Command::new(env!("CARGO_BIN_EXE_raftkv-server"))
            .args([
                "--id",
                &id.to_string(),
                "--cluster",
                cluster,
                "--snapshot-every",
                "50",
            ])
            .arg("--data")
            .arg(dir.join(format!("n{id}")))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn raftkv-server"),
    )
}

fn wait_for_leader(c: &mut Client, ids: &[u64], deadline: Duration) -> u64 {
    let end = Instant::now() + deadline;
    while Instant::now() < end {
        for &id in ids {
            if let Ok(s) = c.status(id) {
                if s.role == Role::Leader {
                    return id;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("no leader elected");
}

#[test]
fn three_node_cluster_survives_leader_crash() {
    let base = 21000 + (std::process::id() % 20000) as u16;
    let spec = format!(
        "1=127.0.0.1:{},2=127.0.0.1:{},3=127.0.0.1:{}",
        base,
        base + 1,
        base + 2
    );
    let dir = std::env::temp_dir().join(format!("raftkv-cluster-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut procs: Vec<Option<Proc>> = (1..=3).map(|i| Some(spawn(i, &spec, &dir))).collect();

    let mut c = Client::new(parse_cluster(&spec).unwrap());
    let leader = wait_for_leader(&mut c, &[1, 2, 3], Duration::from_secs(10));

    for i in 0..100 {
        c.write(Op::Append {
            key: b"log".to_vec(),
            value: format!("{i};").into_bytes(),
        })
        .unwrap();
    }
    c.put(b"k", b"before").unwrap();

    // Kill the leader; the other two elect a new one and keep serving.
    procs[leader as usize - 1] = None;
    let others: Vec<u64> = (1..=3).filter(|&x| x != leader).collect();
    let new_leader = wait_for_leader(&mut c, &others, Duration::from_secs(10));
    assert_ne!(new_leader, leader);
    assert_eq!(c.get(b"k").unwrap().unwrap(), b"before");
    c.put(b"k", b"after").unwrap();
    let r = c
        .write(Op::Cas {
            key: b"k".to_vec(),
            expected: Some(b"after".to_vec()),
            new: Some(b"cas".to_vec()),
        })
        .unwrap();
    assert!(matches!(r, Reply::Cas { ok: true, .. }));

    // Restart the old leader from its disk; it must catch up (via snapshot,
    // since the threshold is low).
    procs[leader as usize - 1] = Some(spawn(leader, &spec, &dir));
    let target = c.status(new_leader).unwrap().commit;
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(s) = c.status(leader) {
            if s.applied >= target {
                assert!(
                    s.snapshot_index > 0,
                    "expected the restarted node to hold a snapshot"
                );
                break;
            }
        }
        assert!(Instant::now() < end, "restarted node did not catch up");
        std::thread::sleep(Duration::from_millis(50));
    }
    let expected: String = (0..100).map(|i| format!("{i};")).collect();
    assert_eq!(c.get(b"log").unwrap().unwrap(), expected.as_bytes());
    drop(procs);
    let _ = std::fs::remove_dir_all(&dir);
}
