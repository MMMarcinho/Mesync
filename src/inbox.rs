use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::Value;

use crate::config::Config;
use crate::message::Message;

pub fn pull_and_store(config: &Config) -> usize {
    let url = format!("{}/messages?host={}", config.server_url, config.host_id);
    let timeout = Duration::from_secs(config.http_timeout);
    let body: Value = match ureq::get(&url).timeout(timeout).call() {
        Ok(resp) => match resp.into_json() {
            Ok(v) => v,
            Err(e) => { eprintln!("pull parse error: {}", e); return 0; }
        },
        Err(e) => { eprintln!("pull failed: {}", e); return 0; }
    };

    let empty = vec![];
    let list = body
        .as_array()
        .unwrap_or_else(|| body.get("messages").and_then(Value::as_array).unwrap_or(&empty));

    let mut stored = 0;
    for raw in list {
        match serde_json::from_value::<Message>(raw.clone()) {
            Ok(msg) => {
                let dest = config.inbox_dir().join(msg.timestamp_filename());
                if dest.exists() {
                    ack(&msg.id, &config.server_url, &config.host_id, timeout);
                    continue;
                }
                if msg.write_atomic(&dest).is_ok() {
                    ack(&msg.id, &config.server_url, &config.host_id, timeout);
                    stored += 1;
                    run_hook(&msg, config);
                }
            }
            Err(e) => eprintln!("failed to parse message: {}", e),
        }
    }

    stored
}

fn ack(msg_id: &str, server_url: &str, host_id: &str, timeout: Duration) {
    let url = format!("{}/messages/{}/ack?host={}", server_url, msg_id, host_id);
    if let Err(e) = ureq::delete(&url).timeout(timeout).call() {
        eprintln!("ack failed for {}: {}", msg_id, e);
    }
}

fn run_hook(msg: &Message, config: &Config) {
    let hook = config.hooks_dir().join(&msg.msg_type);
    if !hook.is_file() {
        return;
    }
    let Ok(meta) = fs::metadata(&hook) else { return };
    if meta.permissions().mode() & 0o111 == 0 {
        return;
    }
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
