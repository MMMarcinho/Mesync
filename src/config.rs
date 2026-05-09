use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::Deserialize;

pub struct Config {
    pub base_dir: PathBuf,
    pub server_url: String,
    pub host_id: String,
    pub poll_interval: u64,
    pub sent_ttl: u64,
    pub http_timeout: u64,
    pub max_message_size: u64,
    pub max_queue_depth: usize,
    pub message_ttl_secs: u64,
    pub auth_token: Option<String>,
}

#[derive(Deserialize, Default)]
struct ConfigFile {
    server_url:       Option<String>,
    host_id:          Option<String>,
    poll_interval:    Option<u64>,
    sent_ttl:         Option<u64>,
    http_timeout:     Option<u64>,
    max_message_size: Option<u64>,
    max_queue_depth:  Option<usize>,
    message_ttl_secs: Option<u64>,
    auth_token:       Option<String>,
}

impl Config {
    /// Load order: env var → config.toml → built-in default.
    pub fn from_env() -> Self {
        let base_dir = env::var("MESYNC_BASE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                env::var("HOME")
                    .map(|h| PathBuf::from(h).join(".daemon"))
                    .unwrap_or_else(|_| PathBuf::from("/tmp/.daemon"))
            });

        let file = load_file(&base_dir);

        Self {
            base_dir,
            server_url:       str_val("MESYNC_SERVER_URL",    file.server_url,    "http://localhost:8080"),
            host_id:          str_val("MESYNC_HOST_ID",       file.host_id,       &system_hostname()),
            poll_interval:    u64_val("MESYNC_POLL_INTERVAL", file.poll_interval, 5),
            sent_ttl:         u64_val("MESYNC_SENT_TTL",      file.sent_ttl,      86400),
            http_timeout:     u64_val("MESYNC_HTTP_TIMEOUT",  file.http_timeout,  10),
            max_message_size: u64_val("MESYNC_MAX_MSG_SIZE",  file.max_message_size, 1_048_576),
            message_ttl_secs: u64_val("MESYNC_MSG_TTL",       file.message_ttl_secs, 3600),
            max_queue_depth:  env::var("MESYNC_MAX_QUEUE_DEPTH")
                                  .ok().and_then(|v| v.parse().ok())
                                  .or(file.max_queue_depth)
                                  .unwrap_or(10_000),
            auth_token: env::var("MESYNC_AUTH_TOKEN").ok()
                            .filter(|s| !s.is_empty())
                            .or(file.auth_token.filter(|s| !s.is_empty())),
        }
    }

    pub fn outbox_dir(&self)     -> PathBuf { self.base_dir.join("outbox") }
    pub fn inbox_dir(&self)      -> PathBuf { self.base_dir.join("inbox") }
    pub fn sent_dir(&self)       -> PathBuf { self.base_dir.join("sent") }
    pub fn failed_dir(&self)     -> PathBuf { self.base_dir.join("failed") }
    pub fn hooks_dir(&self)      -> PathBuf { self.base_dir.join("hooks") }
    pub fn processing_dir(&self) -> PathBuf { self.base_dir.join("processing") }
    pub fn hub_data_dir(&self)   -> PathBuf { self.base_dir.join("hub_data") }

    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            self.outbox_dir(),
            self.inbox_dir(),
            self.sent_dir(),
            self.failed_dir(),
            self.hooks_dir(),
            self.processing_dir(),
        ] {
            fs::create_dir_all(dir)?;
        }
        Ok(())
    }
}

fn system_hostname() -> String {
    hostname::get()
        .map(|h| h.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "localhost".to_string())
}

fn load_file(base_dir: &Path) -> ConfigFile {
    let path = base_dir.join("config.toml");
    let Ok(text) = fs::read_to_string(&path) else { return ConfigFile::default() };
    toml::from_str(&text).unwrap_or_else(|e| {
        eprintln!("warning: config.toml parse error: {}", e);
        ConfigFile::default()
    })
}

fn str_val(env_key: &str, file_val: Option<String>, default: &str) -> String {
    env::var(env_key).ok().or(file_val).unwrap_or_else(|| default.to_string())
}

fn u64_val(env_key: &str, file_val: Option<u64>, default: u64) -> u64 {
    env::var(env_key)
        .ok()
        .and_then(|v| v.parse().ok())
        .or(file_val)
        .unwrap_or(default)
}
