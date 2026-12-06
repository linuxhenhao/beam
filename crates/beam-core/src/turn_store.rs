//! Durable per-turn records under `state/turns/<session>/<turn>.json`.

use std::path::PathBuf;

use anyhow::{Context, Result};

use crate::BeamPaths;
use crate::persist::{atomic_write_json, read_json};
use crate::turn::TurnRecord;

fn validate_id(label: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        anyhow::bail!("{label} must not be empty");
    }
    Ok(())
}

pub fn turn_record_path(paths: &BeamPaths, session_id: &str, turn_id: &str) -> Result<PathBuf> {
    validate_id("session_id", session_id)?;
    validate_id("turn_id", turn_id)?;
    Ok(paths.turn_record_json(session_id, turn_id))
}

pub fn turn_records_for_session(paths: &BeamPaths, session_id: &str) -> Result<Vec<TurnRecord>> {
    validate_id("session_id", session_id)?;
    let dir = paths.session_turns_dir(session_id);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let mut records = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        if let Some(record) = read_json::<TurnRecord>(&path)? {
            records.push(record);
        }
    }
    records.sort_by_key(|record| record.created_at);
    Ok(records)
}

pub fn write_turn_record(paths: &BeamPaths, record: &TurnRecord) -> Result<()> {
    let path = turn_record_path(paths, &record.session_id, &record.turn_id)?;
    atomic_write_json(&path, record)
        .with_context(|| format!("failed to persist turn {}", record.turn_id))
}

pub fn read_turn_record(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
) -> Result<Option<TurnRecord>> {
    let path = turn_record_path(paths, session_id, turn_id)?;
    read_json(&path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turn::{TurnOrigin, TurnReplyContext};

    fn temp_paths(label: &str) -> BeamPaths {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        BeamPaths::from_root(std::env::temp_dir().join(format!(
            "beam-turn-store-{label}-{nanos}-{}",
            std::process::id()
        )))
    }

    fn sample_record(session_id: &str, turn_id: &str) -> TurnRecord {
        TurnRecord::new(
            session_id,
            turn_id,
            TurnOrigin::Lark,
            TurnReplyContext {
                lark_app_id: "app".to_string(),
                chat_id: "chat".to_string(),
                root_message_id: Some("root".to_string()),
                quote_message_id: Some("quote".to_string()),
                sender_open_id: Some("ou_sender".to_string()),
                owner_fallback_open_id: Some("ou_owner".to_string()),
                scope: crate::session::SessionScope::Thread,
                chat_type: Some("group".to_string()),
            },
        )
    }

    #[test]
    fn roundtrip_and_list() {
        let paths = temp_paths("roundtrip");
        let record = sample_record("session-1", "turn-1");
        write_turn_record(&paths, &record).unwrap();
        assert_eq!(
            read_turn_record(&paths, "session-1", "turn-1").unwrap(),
            Some(record.clone())
        );
        let listed = turn_records_for_session(&paths, "session-1").unwrap();
        assert_eq!(listed, vec![record]);
        let _ = std::fs::remove_dir_all(paths.root());
    }

    #[test]
    fn unsafe_ids_are_encoded_as_single_path_segments() {
        let paths = temp_paths("encode");
        let record = sample_record("../session/../x", "../turn");
        write_turn_record(&paths, &record).unwrap();

        let session_dir = paths.session_turns_dir("../session/../x");
        assert!(session_dir.starts_with(paths.turns_dir()));
        assert_eq!(
            session_dir.components().count(),
            paths.turns_dir().components().count() + 1
        );
        assert_eq!(
            read_turn_record(&paths, "../session/../x", "../turn").unwrap(),
            Some(record)
        );
        let _ = std::fs::remove_dir_all(paths.root());
    }

    #[test]
    fn empty_ids_are_rejected() {
        let paths = temp_paths("empty");
        assert!(turn_record_path(&paths, "", "turn").is_err());
        assert!(turn_record_path(&paths, "session", " ").is_err());
    }
}
