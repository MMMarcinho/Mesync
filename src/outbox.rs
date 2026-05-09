use std::fs;
use std::time::Duration;

use anyhow::Result;

use crate::config::Config;
use crate::message::Message;

pub fn scan_and_send(config: &Config) -> Result<(usize, usize)> {
    let mut messages: Vec<(std::path::PathBuf, Message)> = fs::read_dir(config.outbox_dir())?
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().map_or(false, |x| x == "json"))
        .filter_map(|e| Message::from_file(&e.path()).ok().map(|m| (e.path(), m)))
        .collect();

    if messages.is_empty() {
        return Ok((0, 0));
    }

    messages.sort_by(|a, b| {
        a.1.priority_order()
            .cmp(&b.1.priority_order())
            .then_with(|| a.1.created_at.cmp(&b.1.created_at))
    });

    let timeout = Duration::from_secs(config.http_timeout);
    let (mut sent, mut failed) = (0, 0);
    for (path, msg) in messages {
        if send_to_server(&msg, &config.server_url, timeout, config.auth_token.as_deref()) {
            fs::rename(&path, config.sent_dir().join(msg.timestamp_filename()))?;
            sent += 1;
        } else {
            fs::rename(&path, config.failed_dir().join(path.file_name().unwrap()))?;
            failed += 1;
        }
    }

    Ok((sent, failed))
}

fn send_to_server(msg: &Message, server_url: &str, timeout: Duration, token: Option<&str>) -> bool {
    let req = with_auth(
        ureq::post(&format!("{}/messages", server_url)).timeout(timeout),
        token,
    );
    match req.send_json(msg) {
        Ok(_) => true,
        Err(e) => { eprintln!("send failed for {}: {}", msg.id, e); false }
    }
}

fn with_auth(req: ureq::Request, token: Option<&str>) -> ureq::Request {
    match token {
        Some(t) => req.set("Authorization", &format!("Bearer {}", t)),
        None    => req,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    fn setup(base: &std::path::Path) -> Config {
        let c = Config {
            base_dir:         base.to_path_buf(),
            server_url:       "http://127.0.0.1:19999".to_string(),
            host_id:          "test".to_string(),
            poll_interval:    5,
            sent_ttl:         3600,
            http_timeout:     10,
            max_message_size: 1_048_576,
            max_queue_depth:  10_000,
            message_ttl_secs: 3600,
            auth_token:       None,
        };
        c.ensure_dirs().unwrap();
        c
    }

    fn queue(cfg: &Config, priority: &str) -> (std::path::PathBuf, Message) {
        let msg = Message::new("t", "s", json!({}), priority, None);
        let path = cfg.outbox_dir().join(msg.timestamp_filename());
        msg.write_atomic(&path).unwrap();
        (path, msg)
    }

    #[test]
    fn empty_outbox_returns_zeros() {
        let dir = tempdir().unwrap();
        assert_eq!(scan_and_send(&setup(dir.path())).unwrap(), (0, 0));
    }

    #[test]
    fn malformed_file_is_skipped() {
        let dir = tempdir().unwrap();
        let cfg = setup(dir.path());
        fs::write(cfg.outbox_dir().join("bad.json"), b"not json").unwrap();
        assert_eq!(scan_and_send(&cfg).unwrap().0, 0);
    }

    #[test]
    fn priority_ordering_high_before_low() {
        let dir = tempdir().unwrap();
        let cfg = setup(dir.path());
        let (_, low)  = queue(&cfg, "low");
        let (_, high) = queue(&cfg, "high");
        let mut msgs = vec![low, high];
        msgs.sort_by(|a, b| a.priority_order().cmp(&b.priority_order()));
        assert_eq!(msgs[0].priority, "high");
    }
}
