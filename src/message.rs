use std::fs;
use std::path::Path;

use anyhow::Result;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub id: String,
    #[serde(rename = "type")]
    pub msg_type: String,
    pub source: String,
    pub priority: String,
    pub created_at: String,
    pub payload: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

impl Message {
    pub fn new(
        msg_type: &str,
        source: &str,
        payload: Value,
        priority: &str,
        target: Option<String>,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            msg_type: msg_type.to_string(),
            source: source.to_string(),
            priority: priority.to_string(),
            created_at: Utc::now().to_rfc3339(),
            payload,
            target,
        }
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let data = fs::read_to_string(path)?;
        Ok(serde_json::from_str(&data)?)
    }

    /// Write to a temp file then atomically rename into place.
    pub fn write_atomic(&self, path: &Path) -> Result<()> {
        let dir = path.parent().expect("path has parent");
        let tmp = dir.join(format!(".{}.tmp", self.id));
        fs::write(&tmp, serde_json::to_string_pretty(self)?)?;
        fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn priority_order(&self) -> u8 {
        match self.priority.as_str() {
            "high" => 0,
            "low"  => 2,
            _      => 1,
        }
    }

    /// YYYYMMDDTHHmmss_<uuid>.json — sortable by creation time.
    pub fn timestamp_filename(&self) -> String {
        let ts: String = self
            .created_at
            .chars()
            .filter(|c| c.is_ascii_alphanumeric())
            .take(15)
            .collect();
        format!("{}_{}.json", ts, self.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    #[test]
    fn creates_required_fields() {
        let m = Message::new("task.event", "host-a", json!({}), "normal", None);
        assert_eq!(m.msg_type, "task.event");
        assert_eq!(m.source, "host-a");
        assert_eq!(m.priority, "normal");
        assert_eq!(m.id.len(), 36);
        assert!(m.target.is_none());
    }

    #[test]
    fn atomic_write_roundtrip() {
        let dir = tempdir().unwrap();
        let m = Message::new("t", "s", json!({"x": 1}), "normal", None);
        let path = dir.path().join("msg.json");
        m.write_atomic(&path).unwrap();
        let loaded = Message::from_file(&path).unwrap();
        assert_eq!(loaded.id, m.id);
        assert_eq!(loaded.payload, json!({"x": 1}));
    }

    #[test]
    fn no_tmp_files_after_write() {
        let dir = tempdir().unwrap();
        let m = Message::new("t", "s", json!({}), "normal", None);
        m.write_atomic(&dir.path().join("msg.json")).unwrap();
        let tmp_count = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().map_or(false, |x| x == "tmp"))
            .count();
        assert_eq!(tmp_count, 0);
    }

    #[test]
    fn priority_sort_order() {
        let mut msgs = vec![
            Message::new("t", "s", json!({}), "low", None),
            Message::new("t", "s", json!({}), "high", None),
            Message::new("t", "s", json!({}), "normal", None),
        ];
        msgs.sort_by_key(|m| m.priority_order());
        assert_eq!(msgs[0].priority, "high");
        assert_eq!(msgs[2].priority, "low");
    }

    #[test]
    fn timestamp_filename_format() {
        let m = Message::new("t", "s", json!({}), "normal", None);
        let name = m.timestamp_filename();
        assert!(name.ends_with(&format!("_{}.json", m.id)));
        let prefix = name.split('_').next().unwrap();
        assert_eq!(prefix.len(), 15);
        assert!(prefix.contains('T'));
    }
}
