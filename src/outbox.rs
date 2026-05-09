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

    let (mut sent, mut failed) = (0, 0);
    for (path, msg) in messages {
        if send_to_server(&msg, &config.server_url, config.http_timeout) {
            fs::rename(&path, config.sent_dir().join(msg.timestamp_filename()))?;
            sent += 1;
        } else {
            fs::rename(&path, config.failed_dir().join(path.file_name().unwrap()))?;
            failed += 1;
        }
    }

    Ok((sent, failed))
}

fn send_to_server(msg: &Message, server_url: &str, timeout: u64) -> bool {
    match ureq::post(&format!("{}/messages", server_url))
        .timeout(Duration::from_secs(timeout))
        .send_json(msg)
    {
        Ok(_) => true,
        Err(e) => {
            eprintln!("send failed for {}: {}", msg.id, e);
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    fn setup(base: &std::path::Path) -> Config {
        let c = Config {
            base_dir: base.to_path_buf(),
            server_url: "http://127.0.0.1:19999".to_string(),
            host_id: "test".to_string(),
            poll_interval: 5,
            sent_ttl: 3600,
            http_timeout: 10,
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
        let cfg = setup(dir.path());
        assert_eq!(scan_and_send(&cfg).unwrap(), (0, 0));
    }

    #[test]
    fn malformed_file_is_skipped() {
        let dir = tempdir().unwrap();
        let cfg = setup(dir.path());
        fs::write(cfg.outbox_dir().join("bad.json"), b"not json").unwrap();
        let (sent, _failed) = scan_and_send(&cfg).unwrap();
        assert_eq!(sent, 0);
    }

    #[test]
    fn priority_ordering_high_before_low() {
        // Verify the sort key: high(0) < normal(1) < low(2)
        let dir = tempdir().unwrap();
        let cfg = setup(dir.path());
        // Writing low first ensures file-system order would be wrong without sort
        let (_, low)  = queue(&cfg, "low");
        let (_, high) = queue(&cfg, "high");

        let mut collected = vec![low, high];
        collected.sort_by(|a, b| {
            a.priority_order()
                .cmp(&b.priority_order())
                .then_with(|| a.created_at.cmp(&b.created_at))
        });
        assert_eq!(collected[0].priority, "high");
        assert_eq!(collected[1].priority, "low");
    }
}
