use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;

use crate::config::Config;

pub fn clean_sent(config: &Config) -> Result<usize> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let cutoff = now.saturating_sub(config.sent_ttl);

    let mut removed = 0;
    for entry in fs::read_dir(config.sent_dir())? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().map_or(false, |x| x == "json") {
            let mtime = entry
                .metadata()?
                .modified()?
                .duration_since(UNIX_EPOCH)?
                .as_secs();
            if mtime < cutoff {
                fs::remove_file(&path)?;
                removed += 1;
            }
        }
    }

    if removed > 0 {
        eprintln!("cleaned {} expired sent file(s)", removed);
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    use filetime::{set_file_mtime, FileTime};
    use serde_json::json;
    use tempfile::tempdir;

    use crate::message::Message;

    fn setup(base: &std::path::Path, ttl: u64) -> Config {
        let c = Config {
            base_dir:         base.to_path_buf(),
            server_url:       String::new(),
            host_id:          String::new(),
            poll_interval:    5,
            sent_ttl:         ttl,
            http_timeout:     10,
            max_message_size: 1_048_576,
            max_queue_depth:  10_000,
            message_ttl_secs: 3600,
            auth_token:       None,
        };
        c.ensure_dirs().unwrap();
        c
    }

    fn put_sent(cfg: &Config) -> std::path::PathBuf {
        let msg = Message::new("t", "s", json!({}), "normal", None);
        let path = cfg.sent_dir().join(msg.timestamp_filename());
        msg.write_atomic(&path).unwrap();
        path
    }

    #[test]
    fn removes_expired_files() {
        let dir = tempdir().unwrap();
        let cfg = setup(dir.path(), 3600);
        let path = put_sent(&cfg);
        // Back-date to Unix epoch — older than any TTL
        set_file_mtime(&path, FileTime::from_unix_time(0, 0)).unwrap();
        assert_eq!(clean_sent(&cfg).unwrap(), 1);
        assert!(!path.exists());
    }

    #[test]
    fn keeps_fresh_files() {
        let dir = tempdir().unwrap();
        let cfg = setup(dir.path(), 3600);
        let path = put_sent(&cfg);
        assert_eq!(clean_sent(&cfg).unwrap(), 0);
        assert!(path.exists());
    }

    #[test]
    fn empty_sent_returns_zero() {
        let dir = tempdir().unwrap();
        let cfg = setup(dir.path(), 60);
        assert_eq!(clean_sent(&cfg).unwrap(), 0);
    }
}
