use std::fs;

use clap::{Parser, Subcommand};
use hostname;
use serde_json::Value;

mod cleaner;
mod config;
mod daemon;
mod inbox;
mod message;
mod outbox;
mod server;

use config::Config;
use message::Message;

#[derive(Parser)]
#[command(name = "mesync", about = "Lightweight cross-machine message sync daemon")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Start the sync daemon
    Start,

    /// Start the central hub server
    Serve {
        #[arg(long, default_value = "0.0.0.0")]
        host: String,
        #[arg(long, default_value_t = 8080)]
        port: u16,
    },

    /// Queue a message into the outbox
    Send {
        /// Message type, e.g. task.event
        msg_type: String,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        target: Option<String>,
        #[arg(long, default_value = "normal", value_parser = ["high", "normal", "low"])]
        priority: String,
        #[arg(long, default_value = "{}")]
        payload: String,
    },

    /// List messages in a folder
    List {
        #[arg(value_parser = ["inbox", "outbox", "sent", "failed"])]
        folder: String,
    },

    /// Move failed messages back to the outbox
    Retry,

    /// Delete all messages from a folder
    Flush {
        #[arg(value_parser = ["inbox", "outbox", "sent", "failed"])]
        folder: String,
    },
}

fn main() {
    let cli = Cli::parse();
    let config = Config::from_env();

    match cli.cmd {
        Cmd::Start => daemon::run(config),

        Cmd::Serve { host, port } => {
            config.ensure_dirs().expect("failed to create dirs");
            server::run_server(
                &host, port,
                &config.hub_data_dir(),
                server::ServerCfg {
                    max_msg_size:    config.max_message_size,
                    max_queue_depth: config.max_queue_depth,
                    auth_token:      config.auth_token.clone(),
                    message_ttl:     config.message_ttl_secs,
                },
            );
        }

        Cmd::Send { msg_type, source, target, priority, payload } => {
            config.ensure_dirs().expect("failed to create dirs");
            let source = source.unwrap_or_else(default_hostname);
            let payload: Value = serde_json::from_str(&payload).expect("invalid payload JSON");
            let msg = Message::new(&msg_type, &source, payload, &priority, target);
            let dest = config.outbox_dir().join(msg.timestamp_filename());
            msg.write_atomic(&dest).expect("failed to write message");
            println!("queued {}  →  {}", msg.id, dest.display());
        }

        Cmd::List { folder } => {
            config.ensure_dirs().expect("failed to create dirs");
            let dir = folder_path(&config, &folder);
            let mut entries: Vec<_> = fs::read_dir(&dir)
                .expect("failed to read dir")
                .filter_map(|e| e.ok())
                .filter(|e| e.path().extension().map_or(false, |x| x == "json"))
                .collect();
            entries.sort_by_key(|e| e.file_name());
            if entries.is_empty() {
                println!("no messages in {}/", folder);
                return;
            }
            for entry in entries {
                let path = entry.path();
                match Message::from_file(&path) {
                    Ok(msg) => {
                        let target = msg.target.as_deref().unwrap_or("(broadcast)");
                        println!(
                            "  {}  [{:6}] {}  {} → {}  {}",
                            path.file_name().unwrap().to_string_lossy(),
                            msg.priority,
                            msg.msg_type,
                            msg.source,
                            target,
                            msg.created_at,
                        );
                    }
                    Err(_) => {
                        println!("  {}  (malformed)", path.file_name().unwrap().to_string_lossy())
                    }
                }
            }
        }

        Cmd::Retry => {
            config.ensure_dirs().expect("failed to create dirs");
            let files: Vec<_> = fs::read_dir(config.failed_dir())
                .expect("failed to read failed/")
                .filter_map(|e| e.ok())
                .filter(|e| e.path().extension().map_or(false, |x| x == "json"))
                .collect();
            if files.is_empty() {
                println!("no failed messages");
                return;
            }
            for entry in &files {
                fs::rename(entry.path(), config.outbox_dir().join(entry.file_name()))
                    .expect("rename failed");
            }
            println!("moved {} message(s) back to outbox/", files.len());
        }

        Cmd::Flush { folder } => {
            config.ensure_dirs().expect("failed to create dirs");
            let dir = folder_path(&config, &folder);
            let files: Vec<_> = fs::read_dir(&dir)
                .expect("failed to read dir")
                .filter_map(|e| e.ok())
                .filter(|e| e.path().extension().map_or(false, |x| x == "json"))
                .collect();
            for entry in &files {
                fs::remove_file(entry.path()).expect("remove failed");
            }
            println!("flushed {} message(s) from {}/", files.len(), folder);
        }
    }
}

fn folder_path(config: &Config, folder: &str) -> std::path::PathBuf {
    match folder {
        "inbox"  => config.inbox_dir(),
        "outbox" => config.outbox_dir(),
        "sent"   => config.sent_dir(),
        "failed" => config.failed_dir(),
        _        => unreachable!(),
    }
}

fn default_hostname() -> String {
    hostname::get()
        .map(|h| h.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "localhost".to_string())
}
