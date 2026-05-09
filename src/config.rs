use std::env;
use std::fs;
use std::path::PathBuf;

use anyhow::Result;

pub struct Config {
    pub base_dir: PathBuf,
    pub server_url: String,
    pub host_id: String,
    pub poll_interval: u64,
    pub sent_ttl: u64,
}

impl Config {
    pub fn from_env() -> Self {
        let base_dir = env::var("MESYNC_BASE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                env::var("HOME")
                    .map(|h| PathBuf::from(h).join(".daemon"))
                    .unwrap_or_else(|_| PathBuf::from("/tmp/.daemon"))
            });

        let host_id = env::var("MESYNC_HOST_ID").unwrap_or_else(|_| {
            fs::read_to_string("/proc/sys/kernel/hostname")
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|_| "localhost".to_string())
        });

        Self {
            base_dir,
            server_url: env::var("MESYNC_SERVER_URL")
                .unwrap_or_else(|_| "http://localhost:8080".to_string()),
            host_id,
            poll_interval: env::var("MESYNC_POLL_INTERVAL")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5),
            sent_ttl: env::var("MESYNC_SENT_TTL")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(86400),
        }
    }

    pub fn outbox_dir(&self) -> PathBuf { self.base_dir.join("outbox") }
    pub fn inbox_dir(&self)  -> PathBuf { self.base_dir.join("inbox") }
    pub fn sent_dir(&self)   -> PathBuf { self.base_dir.join("sent") }
    pub fn failed_dir(&self) -> PathBuf { self.base_dir.join("failed") }
    pub fn hooks_dir(&self)  -> PathBuf { self.base_dir.join("hooks") }

    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            self.outbox_dir(),
            self.inbox_dir(),
            self.sent_dir(),
            self.failed_dir(),
            self.hooks_dir(),
        ] {
            fs::create_dir_all(dir)?;
        }
        Ok(())
    }
}
