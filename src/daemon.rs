use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::cleaner::clean_sent;
use crate::config::Config;
use crate::inbox::pull_and_store;
use crate::outbox::scan_and_send;

pub fn run(config: Config) {
    config.ensure_dirs().expect("failed to create daemon directories");

    let running = Arc::new(AtomicBool::new(true));
    let r = Arc::clone(&running);
    ctrlc::set_handler(move || {
        eprintln!("mesync daemon stopping");
        r.store(false, Ordering::SeqCst);
    })
    .expect("failed to set signal handler");

    eprintln!(
        "mesync daemon started (host={} server={} interval={}s)",
        config.host_id, config.server_url, config.poll_interval,
    );

    while running.load(Ordering::SeqCst) {
        tick(&config);
        thread::sleep(Duration::from_secs(config.poll_interval));
    }
}

fn tick(config: &Config) {
    match scan_and_send(config) {
        Ok((s, f)) if s > 0 || f > 0 => eprintln!("outbox: sent={} failed={}", s, f),
        Err(e) => eprintln!("outbox error: {}", e),
        _ => {}
    }

    let received = pull_and_store(config);
    if received > 0 {
        eprintln!("inbox: received={}", received);
    }

    if let Err(e) = clean_sent(config) {
        eprintln!("cleaner error: {}", e);
    }
}
