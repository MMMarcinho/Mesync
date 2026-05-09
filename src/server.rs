use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tiny_http::{Header, Method, Request, Response, Server};
use uuid::Uuid;

pub struct State {
    messages: HashMap<String, Value>,
    queues: HashMap<String, Vec<String>>,
}

impl State {
    fn new() -> Self {
        Self { messages: HashMap::new(), queues: HashMap::new() }
    }
}

pub fn run_server(host: &str, port: u16) {
    let addr = format!("{}:{}", host, port);
    let server = Server::http(&addr).expect("failed to start server");
    eprintln!("mesync server listening on {}", addr);
    let state = Arc::new(Mutex::new(State::new()));

    for mut request in server.incoming_requests() {
        let state = Arc::clone(&state);
        std::thread::spawn(move || {
            let method = request.method().clone();
            let url = request.url().to_string();
            let (path, query) = split_path_query(&url);
            let params = parse_qs(&query);
            let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
            let body = if matches!(method, Method::Post) { read_body(&mut request) } else { vec![] };

            let (status, resp_body) = dispatch(&method, &parts, &params, &body, &state);
            let data = serde_json::to_vec(&resp_body).unwrap_or_default();
            let ct = Header::from_bytes("Content-Type", "application/json").unwrap();
            let _ = request.respond(Response::from_data(data).with_status_code(status).with_header(ct));
        });
    }
}

// ── pure dispatch — no tiny_http types, easily unit-tested ────────────────

fn dispatch(
    method: &Method,
    parts: &[&str],
    params: &HashMap<String, String>,
    body: &[u8],
    state: &Arc<Mutex<State>>,
) -> (u16, Value) {
    match (method, parts) {
        (Method::Get, ["health"]) => (200, json!({"status": "ok"})),

        (Method::Get, ["messages"]) => {
            let host = params.get("host").map(String::as_str).unwrap_or("");
            if host.is_empty() {
                return (400, json!({"error": "host param required"}));
            }
            let mut st = state.lock().unwrap();
            st.queues.entry(host.to_string()).or_default();
            let msgs: Vec<Value> = st.queues[host]
                .iter()
                .filter_map(|id| st.messages.get(id).cloned())
                .collect();
            (200, json!({"messages": msgs}))
        }

        (Method::Post, ["messages"]) => {
            let mut msg: Value = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(e) => return (400, json!({"error": e.to_string()})),
            };
            if msg.get("id").map_or(true, Value::is_null) {
                msg["id"] = json!(Uuid::new_v4().to_string());
            }
            let msg_id = msg["id"].as_str().unwrap_or("").to_string();
            let source = msg["source"].as_str().unwrap_or("").to_string();
            let target = msg["target"].as_str().map(str::to_string);

            let mut st = state.lock().unwrap();
            st.messages.insert(msg_id.clone(), msg);
            match target {
                Some(t) => st.queues.entry(t).or_default().push(msg_id.clone()),
                None => {
                    for (host, queue) in st.queues.iter_mut() {
                        if *host != source {
                            queue.push(msg_id.clone());
                        }
                    }
                }
            }
            (202, json!({"status": "accepted", "id": msg_id}))
        }

        (Method::Delete, ["messages", msg_id, "ack"]) => {
            let host = params.get("host").map(String::as_str).unwrap_or("");
            let msg_id = msg_id.to_string();
            let mut st = state.lock().unwrap();
            if let Some(q) = st.queues.get_mut(host) {
                q.retain(|id| *id != msg_id);
            }
            if !st.queues.values().any(|q| q.contains(&msg_id)) {
                st.messages.remove(&msg_id);
            }
            (200, json!({"status": "acked"}))
        }

        _ => (404, json!({"error": "not found"})),
    }
}

fn read_body(request: &mut Request) -> Vec<u8> {
    let mut buf = Vec::new();
    let _ = request.as_reader().read_to_end(&mut buf);
    buf
}

fn split_path_query(url: &str) -> (String, String) {
    match url.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (url.to_string(), String::new()),
    }
}

fn parse_qs(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh() -> Arc<Mutex<State>> {
        Arc::new(Mutex::new(State::new()))
    }

    fn msg_body(id: &str, source: &str, target: Option<&str>) -> Vec<u8> {
        let mut m = json!({
            "id": id, "type": "t", "source": source,
            "priority": "normal", "created_at": "2024-01-01T00:00:00+00:00",
            "payload": {}
        });
        if let Some(t) = target { m["target"] = json!(t); }
        serde_json::to_vec(&m).unwrap()
    }

    fn post(state: &Arc<Mutex<State>>, id: &str, source: &str, target: Option<&str>) -> (u16, Value) {
        dispatch(&Method::Post, &["messages"], &HashMap::new(), &msg_body(id, source, target), state)
    }

    fn get(state: &Arc<Mutex<State>>, host: &str) -> (u16, Value) {
        let p = HashMap::from([("host".to_string(), host.to_string())]);
        dispatch(&Method::Get, &["messages"], &p, &[], state)
    }

    fn ack(state: &Arc<Mutex<State>>, msg_id: &str, host: &str) -> (u16, Value) {
        let p = HashMap::from([("host".to_string(), host.to_string())]);
        dispatch(&Method::Delete, &["messages", msg_id, "ack"], &p, &[], state)
    }

    #[test]
    fn health() {
        let (s, b) = dispatch(&Method::Get, &["health"], &HashMap::new(), &[], &fresh());
        assert_eq!(s, 200);
        assert_eq!(b["status"], "ok");
    }

    #[test]
    fn broadcast_skips_sender() {
        let st = fresh();
        get(&st, "host-b"); // register
        let (s, _) = post(&st, "msg-1", "host-a", None);
        assert_eq!(s, 202);
        let (_, b) = get(&st, "host-b");
        assert_eq!(b["messages"].as_array().unwrap().len(), 1);
        let (_, a) = get(&st, "host-a");
        assert_eq!(a["messages"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn targeted_delivery() {
        let st = fresh();
        get(&st, "host-b");
        get(&st, "host-c");
        post(&st, "msg-2", "host-a", Some("host-b"));
        let (_, b) = get(&st, "host-b");
        let (_, c) = get(&st, "host-c");
        assert_eq!(b["messages"].as_array().unwrap().len(), 1);
        assert_eq!(c["messages"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn ack_clears_queue() {
        let st = fresh();
        get(&st, "host-b");
        post(&st, "msg-3", "host-a", None);
        ack(&st, "msg-3", "host-b");
        let (_, b) = get(&st, "host-b");
        assert_eq!(b["messages"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn missing_host_param_is_400() {
        let (s, _) = dispatch(&Method::Get, &["messages"], &HashMap::new(), &[], &fresh());
        assert_eq!(s, 400);
    }

    #[test]
    fn unknown_route_is_404() {
        let (s, _) = dispatch(&Method::Get, &["unknown"], &HashMap::new(), &[], &fresh());
        assert_eq!(s, 404);
    }
}
