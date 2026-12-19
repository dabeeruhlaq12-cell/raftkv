//! A small threaded TCP runtime for running real clusters, and a client.
//!
//! One event-loop thread owns the [`KvServer`]; everything else (accepting
//! connections, reading frames, writing to peers, ticking) happens on helper
//! threads that talk to it over a channel. This keeps the consensus code
//! single-threaded, exactly as it runs in the simulator.
//!
//! Wire format: every frame is a little-endian `u32` length followed by the
//! payload. A connection starts with a hello frame saying whether it is a
//! peer (and which node) or a client.

use crate::codec::{Dec, Enc, Wire};
use crate::kv::{KvStore, Op, Reply};
use crate::raft::{Config, Status};
use crate::server::{ClientRequest, ClientResponse, KvServer};
use crate::storage::FileStorage;
use crate::types::*;
use std::collections::BTreeMap;
use std::io::{self, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

const MAX_FRAME: usize = 64 << 20;

pub fn write_frame(w: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(payload);
    w.write_all(&buf)
}

pub fn read_frame(r: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len)?;
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut buf = vec![0; len];
    r.read_exact(&mut buf)?;
    Ok(buf)
}

fn bad(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

/// Parse `1=127.0.0.1:7001,2=127.0.0.1:7002,...`.
pub fn parse_cluster(spec: &str) -> Result<BTreeMap<NodeId, SocketAddr>, String> {
    let mut m = BTreeMap::new();
    for part in spec.split(',').filter(|s| !s.is_empty()) {
        let (id, addr) = part
            .split_once('=')
            .ok_or_else(|| format!("expected ID=HOST:PORT, got {part:?}"))?;
        let id: NodeId = id
            .trim()
            .parse()
            .map_err(|_| format!("bad node id {id:?}"))?;
        if id == 0 {
            return Err("node ids start at 1".into());
        }
        let addr = addr
            .trim()
            .to_socket_addrs()
            .map_err(|e| format!("{addr}: {e}"))?
            .next()
            .ok_or_else(|| format!("{addr}: no address"))?;
        m.insert(id, addr);
    }
    if m.is_empty() {
        return Err("empty cluster".into());
    }
    Ok(m)
}

// ----- server ---------------------------------------------------------------

pub struct ServerOptions {
    pub id: NodeId,
    pub cluster: BTreeMap<NodeId, SocketAddr>,
    pub data_dir: PathBuf,
    pub tick: Duration,
    pub snapshot_threshold: u64,
}

enum Ev {
    Tick,
    Peer(Envelope),
    ClientConn(u64, TcpStream),
    Client(u64, u64, ClientRequest),
    ClientGone(u64),
}

/// Run a node until the process is killed.
pub fn run_server(opts: ServerOptions) -> io::Result<()> {
    let listen = *opts
        .cluster
        .get(&opts.id)
        .ok_or_else(|| bad("this node's id is not in the cluster"))?;
    let mut cfg = Config::new(opts.id, opts.cluster.keys().copied().collect());
    cfg.snapshot_threshold = opts.snapshot_threshold;
    cfg.seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let storage = FileStorage::open(&opts.data_dir)?;
    let mut server = KvServer::new(cfg, Box::new(storage), KvStore::default())?;

    let (tx, rx) = mpsc::channel::<Ev>();
    let listener = TcpListener::bind(listen)?;
    {
        let tx = tx.clone();
        thread::spawn(move || accept_loop(listener, tx));
    }
    {
        let tx = tx.clone();
        let tick = opts.tick;
        thread::spawn(move || loop {
            thread::sleep(tick);
            if tx.send(Ev::Tick).is_err() {
                return;
            }
        });
    }
    let mut peers: BTreeMap<NodeId, SyncSender<Vec<u8>>> = BTreeMap::new();
    for (&id, &addr) in &opts.cluster {
        if id != opts.id {
            let (ptx, prx) = mpsc::sync_channel(4096);
            let me = opts.id;
            thread::spawn(move || peer_writer(me, addr, prx));
            peers.insert(id, ptx);
        }
    }
    eprintln!("raftkv node {} listening on {listen}", opts.id);

    let mut clients: BTreeMap<u64, TcpStream> = BTreeMap::new();
    let mut routes: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut next_req = 1u64;
    let mut last_role = None;
    for ev in rx {
        match ev {
            Ev::Tick => server.tick(),
            Ev::Peer(env) => {
                if env.to == opts.id {
                    server.step(env)
                }
            }
            Ev::ClientConn(conn, s) => {
                clients.insert(conn, s);
            }
            Ev::ClientGone(conn) => {
                clients.remove(&conn);
            }
            Ev::Client(conn, client_req, req) => {
                let id = next_req;
                next_req += 1;
                routes.insert(id, (conn, client_req));
                server.handle_client(id, req);
            }
        }
        for env in server.take_messages() {
            if let Some(p) = peers.get(&env.to) {
                // A full queue means the peer is unreachable; Raft tolerates
                // loss, so drop rather than block the event loop.
                match p.try_send(env.to_bytes()) {
                    Ok(()) | Err(TrySendError::Full(_)) => {}
                    Err(TrySendError::Disconnected(_)) => {}
                }
            }
        }
        for (id, resp) in server.take_responses() {
            if let Some((conn, client_req)) = routes.remove(&id) {
                if let Some(s) = clients.get_mut(&conn) {
                    let mut e = Enc::new();
                    e.u64(client_req);
                    resp.enc(&mut e);
                    if write_frame(s, &e.buf).is_err() {
                        clients.remove(&conn);
                    }
                }
            }
        }
        let st = server.node().status();
        if last_role != Some((st.role, st.term)) {
            eprintln!(
                "node {}: {:?} in term {} (leader {:?}, commit {})",
                st.id, st.role, st.term, st.leader, st.commit
            );
            last_role = Some((st.role, st.term));
        }
    }
    Ok(())
}

fn accept_loop(listener: TcpListener, tx: Sender<Ev>) {
    let mut next_conn = 1u64;
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let _ = stream.set_nodelay(true);
        let conn = next_conn;
        next_conn += 1;
        let tx = tx.clone();
        thread::spawn(move || {
            let _ = serve_conn(conn, stream, &tx);
            let _ = tx.send(Ev::ClientGone(conn));
        });
    }
}

fn serve_conn(conn: u64, stream: TcpStream, tx: &Sender<Ev>) -> io::Result<()> {
    let mut r = BufReader::new(stream.try_clone()?);
    let hello = read_frame(&mut r)?;
    let mut d = Dec::new(&hello);
    match d.u8().map_err(bad)? {
        0 => {
            // Peer connection: a stream of envelopes.
            loop {
                let f = read_frame(&mut r)?;
                let env = Envelope::from_bytes(&f).map_err(bad)?;
                if tx.send(Ev::Peer(env)).is_err() {
                    return Ok(());
                }
            }
        }
        1 => {
            let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
            tx.send(Ev::ClientConn(conn, stream))
                .map_err(|_| bad("server stopped"))?;
            loop {
                let f = read_frame(&mut r)?;
                let mut d = Dec::new(&f);
                let req_id = d.u64().map_err(bad)?;
                let req = ClientRequest::dec(&mut d).map_err(bad)?;
                if tx.send(Ev::Client(conn, req_id, req)).is_err() {
                    return Ok(());
                }
            }
        }
        _ => Err(bad("bad hello")),
    }
}

fn peer_writer(me: NodeId, addr: SocketAddr, rx: Receiver<Vec<u8>>) {
    let mut conn: Option<TcpStream> = None;
    let mut backoff_until = Instant::now();
    for msg in rx {
        if conn.is_none() {
            if Instant::now() < backoff_until {
                continue; // drop: the peer is down
            }
            match TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
                Ok(mut s) => {
                    let _ = s.set_nodelay(true);
                    let _ = s.set_write_timeout(Some(Duration::from_millis(500)));
                    let mut e = Enc::new();
                    e.u8(0);
                    e.u64(me);
                    if write_frame(&mut s, &e.buf).is_ok() {
                        conn = Some(s);
                    }
                }
                Err(_) => {
                    backoff_until = Instant::now() + Duration::from_millis(100);
                    continue;
                }
            }
        }
        if let Some(s) = conn.as_mut() {
            if write_frame(s, &msg).is_err() {
                conn = None;
            }
        }
    }
}

// ----- client ---------------------------------------------------------------

#[derive(Debug)]
pub enum ClientError {
    /// No server answered within the deadline.
    Unavailable(String),
    /// The session expired; the outcome of the last write is unknown.
    SessionExpired,
    Protocol(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Unavailable(s) => write!(f, "cluster unavailable: {s}"),
            ClientError::SessionExpired => {
                write!(f, "session expired; last write may or may not have applied")
            }
            ClientError::Protocol(s) => write!(f, "protocol error: {s}"),
        }
    }
}

impl std::error::Error for ClientError {}

/// A blocking client with a session for exactly-once writes. Follows leader
/// hints and retries on failure, reusing the same sequence number so a write
/// is applied at most once even if it is sent several times.
pub struct Client {
    cluster: BTreeMap<NodeId, SocketAddr>,
    target: NodeId,
    conn: Option<BufReader<TcpStream>>,
    session: Option<u64>,
    seq: u64,
    next_req: u64,
    pub timeout: Duration,
}

impl Client {
    pub fn new(cluster: BTreeMap<NodeId, SocketAddr>) -> Self {
        let target = *cluster.keys().next().expect("empty cluster");
        Client {
            cluster,
            target,
            conn: None,
            session: None,
            seq: 0,
            next_req: 1,
            timeout: Duration::from_secs(10),
        }
    }

    fn rotate(&mut self, hint: Option<NodeId>) {
        self.conn = None;
        self.target = match hint {
            Some(h) if self.cluster.contains_key(&h) && h != self.target => h,
            _ => {
                let ids: Vec<NodeId> = self.cluster.keys().copied().collect();
                let i = ids.iter().position(|&x| x == self.target).unwrap_or(0);
                ids[(i + 1) % ids.len()]
            }
        };
    }

    fn try_once(&mut self, req: &ClientRequest) -> io::Result<ClientResponse> {
        if self.conn.is_none() {
            let addr = self.cluster[&self.target];
            let mut s = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
            s.set_nodelay(true)?;
            s.set_read_timeout(Some(Duration::from_millis(1500)))?;
            write_frame(&mut s, &[1])?;
            self.conn = Some(BufReader::new(s));
        }
        let r = self.conn.as_mut().unwrap();
        let id = self.next_req;
        self.next_req += 1;
        let mut e = Enc::new();
        e.u64(id);
        req.enc(&mut e);
        write_frame(r.get_mut(), &e.buf)?;
        loop {
            let f = read_frame(r)?;
            let mut d = Dec::new(&f);
            let rid = d.u64().map_err(bad)?;
            let resp = ClientResponse::dec(&mut d).map_err(bad)?;
            if rid == id {
                return Ok(resp);
            }
        }
    }

    /// Send a request, following leader hints until it succeeds or times out.
    pub fn call(&mut self, req: &ClientRequest) -> Result<Reply, ClientError> {
        let deadline = Instant::now() + self.timeout;
        let mut last = String::from("no attempt");
        while Instant::now() < deadline {
            match self.try_once(req) {
                Ok(ClientResponse::Reply(r)) => return Ok(r),
                Ok(ClientResponse::NotLeader { leader }) => {
                    last = format!("node {} is not the leader", self.target);
                    self.rotate(leader);
                    if leader.is_none() {
                        thread::sleep(Duration::from_millis(50));
                    }
                }
                Ok(ClientResponse::Retry) => {
                    last = "leadership changed".into();
                    thread::sleep(Duration::from_millis(20));
                }
                Ok(ClientResponse::Status(_)) => {
                    return Err(ClientError::Protocol("unexpected status".into()))
                }
                Err(e) => {
                    last = format!("node {}: {e}", self.target);
                    self.rotate(None);
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
        Err(ClientError::Unavailable(last))
    }

    fn ensure_session(&mut self) -> Result<u64, ClientError> {
        if let Some(s) = self.session {
            return Ok(s);
        }
        match self.call(&ClientRequest::Register)? {
            Reply::Registered { client } => {
                self.session = Some(client);
                self.seq = 0;
                Ok(client)
            }
            r => Err(ClientError::Protocol(format!("register: {r:?}"))),
        }
    }

    pub fn write(&mut self, op: Op) -> Result<Reply, ClientError> {
        let client = self.ensure_session()?;
        self.seq += 1;
        let req = ClientRequest::Write {
            client,
            seq: self.seq,
            op,
        };
        match self.call(&req)? {
            Reply::SessionExpired => {
                self.session = None;
                Err(ClientError::SessionExpired)
            }
            r => Ok(r),
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        match self.call(&ClientRequest::Read { key: key.to_vec() })? {
            Reply::Value(v) => Ok(v),
            r => Err(ClientError::Protocol(format!("get: {r:?}"))),
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        self.write(Op::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        })
        .map(|_| ())
    }

    /// Status of one specific node (no redirection).
    pub fn status(&mut self, node: NodeId) -> Result<Status, ClientError> {
        let saved = self.target;
        self.conn = None;
        self.target = node;
        let r = self.try_once(&ClientRequest::Status);
        self.conn = None;
        self.target = saved;
        match r {
            Ok(ClientResponse::Status(s)) => Ok(s),
            Ok(other) => Err(ClientError::Protocol(format!("{other:?}"))),
            Err(e) => Err(ClientError::Unavailable(e.to_string())),
        }
    }
}
