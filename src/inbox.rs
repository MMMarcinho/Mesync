use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::Value;

use crate::config::Config;
use crate::message::Message;

pub fn pull_and_store(config: &Config) -> usize {
    let timeout = Duration::from_secs(config.http_timeout);

    // Recover messages written to processing/ before a previous crash
    let recovered = recover_processing(config, timeout);
    if recovered > 0 {
        eprintln!("inbox: recovered {} in-flight message(s)", recovered);
    }

    let url = format!("{}/messages?host={}", config.server_url, config.host_id);
    let body: Value = match with_auth(ureq::get(&url).timeout(timeout), config.auth_token.as_deref()).call() {
        Ok(resp) => match resp.into_json() {
            Ok(v)  => v,
            Err(e) => { eprintln!("pull parse error: {}", e); return recovered; }
        },
        Err(e) => { eprintln!("pull failed: {}", e); return recovered; }
    };

    let empty = vec![];
    let list = body.as_array()
        .unwrap_or_else(|| body.get("messages").and_then(Value::as_array).unwrap_or(&empty));

    let mut stored = 0;
    for raw in list {
        let Ok(msg) = serde_json::from_value::<Message>(raw.clone()) else {
            eprintln!("failed to parse message");
            continue;
        };

        let inbox_dest = config.inbox_dir().join(msg.timestamp_filename());
        if inbox_dest.exists() {
            // Already fully processed — just clear the hub queue entry
            ack(&msg.id, &config.server_url, &config.host_id, timeout, config.auth_token.as_deref());
            continue;
        }

        // Write to processing/ first, then ack, then hook, then move to inbox/
        // This closes the crash window: recovery picks up any processing/ files on next tick
        let proc_path = config.processing_dir().join(msg.timestamp_filename());
        if msg.write_atomic(&proc_path).is_ok() {
            ack(&msg.id, &config.server_url, &config.host_id, timeout, config.auth_token.as_deref());
            run_hook(&msg, config);
            fs::rename(&proc_path, &inbox_dest).ok();
            stored += 1;
        }
    }

    recovered + stored
}

/// Re-ack and re-run hooks for any messages left in processing/ from a prior crash.
fn recover_processing(config: &Config, timeout: Duration) -> usize {
    let Ok(iter) = fs::read_dir(config.processing_dir()) else { return 0 };
    let mut count = 0;
    for entry in iter.filter_map(|e| e.ok()) {
        let path = entry.path();
        if path.extension().map_or(false, |x| x == "json") {
            if let Ok(msg) = Message::from_file(&path) {
                // Ack is idempotent — hub may already have dropped it, that's fine
                ack(&msg.id, &config.server_url, &config.host_id, timeout, config.auth_token.as_deref());
                run_hook(&msg, config);
                let dest = config.inbox_dir().join(path.file_name().unwrap());
                fs::rename(&path, &dest).ok();
                count += 1;
            }
        }
    }
    count
}

fn ack(msg_id: &str, server_url: &str, host_id: &str, timeout: Duration, token: Option<&str>) {
    let url = format!("{}/messages/{}/ack?host={}", server_url, msg_id, host_id);
    if let Err(e) = with_auth(ureq::delete(&url).timeout(timeout), token).call() {
        eprintln!("ack failed for {}: {}", msg_id, e);
    }
}

fn with_auth(req: ureq::Request, token: Option<&str>) -> ureq::Request {
    match token {
        Some(t) => req.set("Authorization", &format!("Bearer {}", t)),
        None    => req,
    }
}

fn run_hook(msg: &Message, config: &Config) {
    let hook = config.hooks_dir().join(&msg.msg_type);
    if !hook.is_file() { return; }
    let Ok(meta) = fs::metadata(&hook) else { return };
    if meta.permissions().mode() & 0o111 == 0 { return; }
    let Ok(payload) = serde_json::to_string(msg) else { return };

    let result = Command::new(&hook)
        .stdin(Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            if let Some(stdin) = child.stdin.as_mut() {
                let _ = stdin.write_all(payload.as_bytes());
            }
            child.wait()
        });

    if let Err(e) = result {
        eprintln!("hook {} failed: {}", hook.display(), e);
    }
}
