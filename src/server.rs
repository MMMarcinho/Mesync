use std::collections::HashMap;
use std::fs;
use std::io::Read as _;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use tiny_http::{Header, Method, Request, Response, Server};
use uuid::Uuid;

// ── Filesystem-backed hub store ───────────────────────────────────────────
//
// Layout under hub_data_dir/:
//   messages/{uuid}.json          — message body (deleted when all acks done)
//   queues/{host}/{uuid}.json     — symlink → ../../messages/{uuid}.json

struct HubStore {
    data_dir: PathBuf,
}

impl HubStore {
    fn new(data_dir: &Path) -> anyhow::Result<Self> {
        fs::create_dir_all(data_dir.join("messages"))?;
        fs::create_dir_all(data_dir.join("queues"))?;
        Ok(Self { data_dir: data_dir.to_path_buf() })
    }

    fn messages_dir(&self) -> PathBuf { self.data_dir.join("messages") }
    fn queues_dir(&self)   -> PathBuf { self.data_dir.join("queues") }
    fn queue_dir(&self, host: &str) -> PathBuf { self.data_dir.join("queues").join(host) }

    fn known_hosts(&self) -> Vec<String> {
        fs::read_dir(self.queues_dir())
            .into_iter().flatten().filter_map(|e| e.ok())
            .filter(|e| e.path().is_dir())
            .filter_map(|e| e.file_name().into_string().ok())
            .collect()
    }

    fn queue_depth(&self, host: &str) -> usize {
        fs::read_dir(self.queue_dir(host))
            .into_iter().flatten().filter_map(|e| e.ok())
            .filter(|e| e.path().extension().map_or(false, |x| x == "json"))
            .count()
    }

    fn register(&self, host: &str) -> anyhow::Result<()> {
        fs::create_dir_all(self.queue_dir(host))?;
        Ok(())
    }

    fn post(&self, msg: Value, source: &str, target: Option<String>, max_depth: usize) -> PostOutcome {
        let msg_id = match msg["id"].as_str() {
            Some(id) => id.to_string(),
            None => return PostOutcome::Err("missing id".into()),
        };

        // Atomic write of the message body
        let msg_path = self.messages_dir().join(format!("{}.json", msg_id));
        let tmp = self.messages_dir().join(format!(".{}.tmp", msg_id));
        let Ok(data) = serde_json::to_string_pretty(&msg) else {
            return PostOutcome::Err("serialize error".into());
        };
        if fs::write(&tmp, &data).is_err() || fs::rename(&tmp, &msg_path).is_err() {
            return PostOutcome::Err("write error".into());
        }

        let sym_target = PathBuf::from("../../messages").join(format!("{}.json", msg_id));

        if let Some(t) = target {
            if self.queue_depth(&t) >= max_depth {
                fs::remove_file(&msg_path).ok();
                return PostOutcome::QueueFull(t);
            }
            let _ = fs::create_dir_all(self.queue_dir(&t));
            let link = self.queue_dir(&t).join(format!("{}.json", msg_id));
            symlink(&sym_target, &link).ok();
        } else {
            let recipients: Vec<String> = self.known_hosts().into_iter()
                .filter(|h| h.as_str() != source)
                .collect();
            let mut any = false;
            for host in &recipients {
                if self.queue_depth(host) >= max_depth { continue; }
                let link = self.queue_dir(host).join(format!("{}.json", msg_id));
                if symlink(&sym_target, &link).is_ok() { any = true; }
            }
            if !any {
                fs::remove_file(&msg_path).ok(); // no recipients — clean up
            }
        }

        PostOutcome::Ok(msg_id)
    }

    fn get_messages(&self, host: &str) -> Vec<Value> {
        let _ = self.register(host);
        let Ok(iter) = fs::read_dir(self.queue_dir(host)) else { return vec![] };
        let mut msgs: Vec<Value> = iter
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().map_or(false, |x| x == "json"))
            .filter_map(|e| {
                let path = e.path();
                match fs::read_to_string(&path) {
                    Ok(text) => serde_json::from_str(&text).ok(),
                    Err(_) => { fs::remove_file(&path).ok(); None } // dangling symlink
                }
            })
            .collect();
        msgs.sort_by(|a, b| {
            a["created_at"].as_str().unwrap_or("").cmp(b["created_at"].as_str().unwrap_or(""))
        });
        msgs
    }

    fn ack(&self, msg_id: &str, host: &str) {
        fs::remove_file(self.queue_dir(host).join(format!("{}.json", msg_id))).ok();
        if !self.is_queued(msg_id) {
            fs::remove_file(self.messages_dir().join(format!("{}.json", msg_id))).ok();
        }
    }

    fn is_queued(&self, msg_id: &str) -> bool {
        let Ok(iter) = fs::read_dir(self.queues_dir()) else { return false };
        for entry in iter.filter_map(|e| e.ok()) {
            if entry.path().is_dir() {
                let link = entry.path().join(format!("{}.json", msg_id));
                if link.symlink_metadata().is_ok() { return true; }
            }
        }
        false
    }

    fn cleanup_expired(&self, ttl_secs: u64) -> usize {
        let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else { return 0 };
        let cutoff = now.as_secs().saturating_sub(ttl_secs);
        let Ok(iter) = fs::read_dir(self.messages_dir()) else { return 0 };
        let mut removed = 0;
        for entry in iter.filter_map(|e| e.ok()) {
            let path = entry.path();
            if !path.extension().map_or(false, |x| x == "json") { continue; }
            let Ok(meta) = entry.metadata() else { continue };
            let Ok(mtime) = meta.modified().and_then(|t| t.duration_since(UNIX_EPOCH).map_err(|_| std::io::Error::other("time"))) else { continue };
            if mtime.as_secs() < cutoff {
                let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("").to_string();
                if let Ok(q_iter) = fs::read_dir(self.queues_dir()) {
                    for q in q_iter.filter_map(|e| e.ok()) {
                        fs::remove_file(q.path().join(format!("{}.json", stem))).ok();
                    }
                }
                fs::remove_file(&path).ok();
                removed += 1;
            }
        }
        removed
    }
}

enum PostOutcome { Ok(String), QueueFull(String), Err(String) }

// ── Server config bundle ──────────────────────────────────────────────────

pub struct ServerCfg {
    pub max_msg_size:    u64,
    pub max_queue_depth: usize,
    pub auth_token:      Option<String>,
    pub message_ttl:     u64,
}

impl Default for ServerCfg {
    fn default() -> Self {
        Self { max_msg_size: 1_048_576, max_queue_depth: 10_000, auth_token: None, message_ttl: 3600 }
    }
}

// ── Entry point ───────────────────────────────────────────────────────────

pub fn run_server(host: &str, port: u16, hub_data_dir: &Path, cfg: ServerCfg) {
    let addr = format!("{}:{}", host, port);
    let server = Server::http(&addr).expect("failed to start server");
    eprintln!("mesync server listening on {}", addr);

    let store = Arc::new(HubStore::new(hub_data_dir).expect("failed to init hub store"));
    let lock  = Arc::new(Mutex::new(()));
    let cfg   = Arc::new(cfg);

    // Background TTL cleanup (every 60 s)
    {
        let store = Arc::clone(&store);
        let lock  = Arc::clone(&lock);
        let ttl   = cfg.message_ttl;
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(60));
            let _g = lock.lock().unwrap();
            let n = store.cleanup_expired(ttl);
            if n > 0 { eprintln!("hub: cleaned {} expired message(s)", n); }
        });
    }

    for mut request in server.incoming_requests() {
        let store = Arc::clone(&store);
        let lock  = Arc::clone(&lock);
        let cfg   = Arc::clone(&cfg);
        thread::spawn(move || {
            let method = request.method().clone();
            let url    = request.url().to_string();
            let (path, query) = split_path_query(&url);
            let params = parse_qs(&query);
            let parts: Vec<&str> = path.trim_matches('/').split('/').collect();

            // Extract bearer token from request before reading body
            let req_token: Option<String> = request.headers().iter()
                .find(|h| h.field.equiv("Authorization"))
                .and_then(|h| h.value.as_str().strip_prefix("Bearer ").map(str::to_string));

            let body = if matches!(method, Method::Post) {
                read_body(&mut request, cfg.max_msg_size)
            } else {
                vec![]
            };

            let (status, resp) = dispatch(
                &method, &parts, &params, &body,
                req_token.as_deref(), &store, &lock, &cfg,
            );
            let data = serde_json::to_vec(&resp).unwrap_or_default();
            let ct = Header::from_bytes("Content-Type", "application/json").unwrap();
            let _ = request.respond(
                Response::from_data(data).with_status_code(status).with_header(ct)
            );
        });
    }
}

// ── Pure dispatch (no tiny_http types — testable without HTTP) ────────────

fn dispatch(
    method:     &Method,
    parts:      &[&str],
    params:     &HashMap<String, String>,
    body:       &[u8],
    req_token:  Option<&str>,
    store:      &HubStore,
    lock:       &Mutex<()>,
    cfg:        &ServerCfg,
) -> (u16, Value) {
    // Auth — skip /health so uptime checks don't need a token
    if let Some(ref expected) = cfg.auth_token {
        if !matches!((method, parts), (Method::Get, ["health"])) {
            if req_token != Some(expected.as_str()) {
                return (401, json!({"error": "unauthorized"}));
            }
        }
    }

    match (method, parts) {
        (Method::Get, ["health"]) => (200, json!({"status": "ok"})),

        (Method::Get, ["messages"]) => {
            let host = params.get("host").map(String::as_str).unwrap_or("");
            if host.is_empty() { return (400, json!({"error": "host param required"})); }
            let _g = lock.lock().unwrap();
            let msgs = store.get_messages(host);
            (200, json!({"messages": msgs}))
        }

        (Method::Post, ["messages"]) => {
            if body.len() as u64 > cfg.max_msg_size {
                return (413, json!({"error": "payload too large"}));
            }
            let mut msg: Value = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(e) => return (400, json!({"error": e.to_string()})),
            };
            if msg.get("id").map_or(true, Value::is_null) {
                msg["id"] = json!(Uuid::new_v4().to_string());
            }
            let source = msg["source"].as_str().unwrap_or("").to_string();
            let target = msg["target"].as_str().filter(|s| !s.is_empty()).map(str::to_string);
            let _g = lock.lock().unwrap();
            match store.post(msg, &source, target, cfg.max_queue_depth) {
                PostOutcome::Ok(id)        => (202, json!({"status": "accepted", "id": id})),
                PostOutcome::QueueFull(h)  => (429, json!({"error": format!("queue full for {}", h)})),
                PostOutcome::Err(e)        => (500, json!({"error": e})),
            }
        }

        (Method::Delete, ["messages", msg_id, "ack"]) => {
            let host = params.get("host").map(String::as_str).unwrap_or("");
            let _g = lock.lock().unwrap();
            store.ack(msg_id, host);
            (200, json!({"status": "acked"}))
        }

        _ => (404, json!({"error": "not found"})),
    }
}

fn read_body(request: &mut Request, max: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    // Read at most max+1 bytes so we can detect an oversized body
    request.as_reader().take(max + 1).read_to_end(&mut buf).ok();
    buf
}

fn split_path_query(url: &str) -> (String, String) {
    match url.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (url.to_string(), String::new()),
    }
}

fn parse_qs(query: &str) -> HashMap<String, String> {
    query.split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

// ── Tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    const MAX_SIZE:  u64   = 1_048_576;
    const MAX_DEPTH: usize = 10_000;

    struct Ctx {
        _dir:  tempfile::TempDir,
        store: HubStore,
        lock:  Mutex<()>,
        cfg:   ServerCfg,
    }

    impl Ctx {
        fn new() -> Self {
            let dir = tempdir().unwrap();
            Ctx {
                store: HubStore::new(dir.path()).unwrap(),
                lock:  Mutex::new(()),
                cfg:   ServerCfg { max_msg_size: MAX_SIZE, max_queue_depth: MAX_DEPTH, auth_token: None, message_ttl: 3600 },
                _dir:  dir,
            }
        }

        fn with_auth(mut self, token: &str) -> Self {
            self.cfg.auth_token = Some(token.to_string());
            self
        }

        fn post(&self, id: &str, source: &str, target: Option<&str>, req_token: Option<&str>) -> (u16, Value) {
            let mut m = json!({"id": id, "type": "t", "source": source,
                "priority": "normal", "created_at": "2024-01-01T00:00:00+00:00", "payload": {}});
            if let Some(t) = target { m["target"] = json!(t); }
            let body = serde_json::to_vec(&m).unwrap();
            dispatch(&Method::Post, &["messages"], &HashMap::new(), &body, req_token, &self.store, &self.lock, &self.cfg)
        }

        fn get(&self, host: &str, req_token: Option<&str>) -> (u16, Value) {
            let p = HashMap::from([("host".to_string(), host.to_string())]);
            dispatch(&Method::Get, &["messages"], &p, &[], req_token, &self.store, &self.lock, &self.cfg)
        }

        fn ack(&self, msg_id: &str, host: &str) -> (u16, Value) {
            let p = HashMap::from([("host".to_string(), host.to_string())]);
            dispatch(&Method::Delete, &["messages", msg_id, "ack"], &p, &[], None, &self.store, &self.lock, &self.cfg)
        }
    }

    #[test]
    fn health() {
        let ctx = Ctx::new();
        let (s, b) = dispatch(&Method::Get, &["health"], &HashMap::new(), &[], None, &ctx.store, &ctx.lock, &ctx.cfg);
        assert_eq!(s, 200);
        assert_eq!(b["status"], "ok");
    }

    #[test]
    fn broadcast_skips_sender() {
        let ctx = Ctx::new();
        ctx.get("host-b", None);
        let (s, _) = ctx.post("msg-1", "host-a", None, None);
        assert_eq!(s, 202);
        let (_, b) = ctx.get("host-b", None);
        assert_eq!(b["messages"].as_array().unwrap().len(), 1);
        let (_, a) = ctx.get("host-a", None);
        assert_eq!(a["messages"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn targeted_delivery() {
        let ctx = Ctx::new();
        ctx.get("host-b", None);
        ctx.get("host-c", None);
        ctx.post("msg-2", "host-a", Some("host-b"), None);
        let (_, b) = ctx.get("host-b", None);
        let (_, c) = ctx.get("host-c", None);
        assert_eq!(b["messages"].as_array().unwrap().len(), 1);
        assert_eq!(c["messages"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn ack_clears_queue_and_file() {
        let ctx = Ctx::new();
        ctx.get("host-b", None);
        ctx.post("msg-3", "host-a", None, None);
        ctx.ack("msg-3", "host-b");
        let (_, b) = ctx.get("host-b", None);
        assert_eq!(b["messages"].as_array().unwrap().len(), 0);
        // message file should be deleted after last ack
        assert!(!ctx.store.messages_dir().join("msg-3.json").exists());
    }

    #[test]
    fn missing_host_returns_400() {
        let ctx = Ctx::new();
        let (s, _) = dispatch(&Method::Get, &["messages"], &HashMap::new(), &[], None, &ctx.store, &ctx.lock, &ctx.cfg);
        assert_eq!(s, 400);
    }

    #[test]
    fn unknown_route_is_404() {
        let ctx = Ctx::new();
        let (s, _) = dispatch(&Method::Get, &["unknown"], &HashMap::new(), &[], None, &ctx.store, &ctx.lock, &ctx.cfg);
        assert_eq!(s, 404);
    }

    #[test]
    fn oversized_body_returns_413() {
        let ctx = Ctx { cfg: ServerCfg { max_msg_size: 10, ..Default::default() }, ..Ctx::new() };
        let body = vec![b'x'; 20];
        let (s, _) = dispatch(&Method::Post, &["messages"], &HashMap::new(), &body, None, &ctx.store, &ctx.lock, &ctx.cfg);
        assert_eq!(s, 413);
    }

    #[test]
    fn auth_required_returns_401() {
        let ctx = Ctx::new().with_auth("secret");
        let (s, _) = ctx.get("host-b", None);
        assert_eq!(s, 401);
        let (s, _) = ctx.get("host-b", Some("wrong"));
        assert_eq!(s, 401);
        let (s, _) = ctx.get("host-b", Some("secret"));
        assert_eq!(s, 200);
    }

    #[test]
    fn health_skips_auth() {
        let ctx = Ctx::new().with_auth("secret");
        let (s, _) = dispatch(&Method::Get, &["health"], &HashMap::new(), &[], None, &ctx.store, &ctx.lock, &ctx.cfg);
        assert_eq!(s, 200);
    }

    #[test]
    fn queue_depth_limit_returns_429() {
        let ctx = Ctx { cfg: ServerCfg { max_queue_depth: 1, ..Default::default() }, ..Ctx::new() };
        ctx.get("host-b", None);
        // First message fills the queue
        let (s1, _) = ctx.post("msg-a", "host-a", Some("host-b"), None);
        assert_eq!(s1, 202);
        // Second message hits the cap
        let (s2, _) = ctx.post("msg-b", "host-a", Some("host-b"), None);
        assert_eq!(s2, 429);
    }

    #[test]
    fn messages_survive_store_reload() {
        let dir = tempdir().unwrap();
        {
            let store = HubStore::new(dir.path()).unwrap();
            store.register("host-b").unwrap();
            store.post(
                json!({"id": "msg-1", "type": "t", "source": "host-a",
                       "priority": "normal", "created_at": "2024-01-01T00:00:00+00:00", "payload": {}}),
                "host-a", None, MAX_DEPTH,
            );
        }
        // Reload from disk — simulates hub restart
        let store2 = HubStore::new(dir.path()).unwrap();
        let msgs = store2.get_messages("host-b");
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0]["id"], "msg-1");
    }

    #[test]
    fn cleanup_removes_expired_messages() {
        let dir = tempdir().unwrap();
        let store = HubStore::new(dir.path()).unwrap();
        store.register("host-b").unwrap();
        store.post(
            json!({"id": "old", "type": "t", "source": "a",
                   "priority": "normal", "created_at": "2024-01-01T00:00:00+00:00", "payload": {}}),
            "a", None, MAX_DEPTH,
        );
        // Back-date the message file to the epoch
        let msg_path = store.messages_dir().join("old.json");
        filetime::set_file_mtime(&msg_path, filetime::FileTime::from_unix_time(0, 0)).unwrap();
        let removed = store.cleanup_expired(3600);
        assert_eq!(removed, 1);
        assert!(!msg_path.exists());
    }
}
