//! `rclone.conf` is encrypted, with its password in the store of the host.
//!
//! Runs a real rclone, from PATH or where Corylus installs it; without one, each
//! test says loudly that it did not run.

use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use rust_rclone::{ConfigPasswordStore, EngineState, RcloneEngine};

#[path = "support/real_rclone.rs"]
mod real_rclone;
use real_rclone::data_dir_with_rclone;

const TOKEN: &str = "INVENTED-TOKEN";

#[derive(Default)]
struct Store {
    password: Mutex<Option<String>>,
    broken: bool,
}

impl ConfigPasswordStore for Store {
    fn get(&self) -> io::Result<Option<String>> {
        if self.broken { Err(io::Error::other("the store is locked")) } else { Ok(self.password.lock().unwrap().clone()) }
    }
    fn set(&self, password: &str) -> io::Result<()> {
        *self.password.lock().unwrap() = Some(password.into());
        Ok(())
    }
}

fn write_clear(data: &Path) {
    let conf = format!("[cloud]\ntype = pcloud\ntoken = {{\"access_token\":\"{TOKEN}\",\"token_type\":\"bearer\",\"expiry\":\"0001-01-01T00:00:00Z\"}}\n");
    std::fs::write(data.join("rclone.conf"), conf).unwrap();
}

fn engine(data: &Path, store: &Arc<Store>) -> Option<RcloneEngine> {
    let Some(cfg) = data_dir_with_rclone(data) else {
        eprintln!("\n=== SKIPPED (no rclone): this test did NOT run ===\n");
        return None;
    };
    let engine = RcloneEngine::new(cfg);
    engine.set_password_store(store.clone());
    Some(engine)
}

/// No file of the data dir, other than the program, has `secret`.
fn in_no_file(data: &Path, secret: &str) -> bool {
    std::fs::read_dir(data).unwrap().map(|e| e.unwrap().path()).filter(|p| p.is_file()).all(|p| {
        !String::from_utf8_lossy(&std::fs::read(p).unwrap()).contains(secret)
    })
}

#[tokio::test]
async fn a_clear_configuration_is_encrypted_and_keeps_its_remotes() {
    let data = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let Some(engine) = engine(data.path(), &store) else { return };
    write_clear(data.path());

    for start in 1..=2 {
        engine.start().await.unwrap();
        assert!(in_no_file(data.path(), TOKEN), "start {start}");
        let password = store.password.lock().unwrap().clone().unwrap();
        assert!(in_no_file(data.path(), &password), "start {start}");
        assert_eq!(engine.rc().list_remotes().await.unwrap(), ["cloud"], "start {start}");
        assert!(!engine.take_config_lost());
        engine.stop().await.unwrap();
    }
}

#[tokio::test]
async fn a_first_connection_is_never_written_in_clear() {
    let data = tempfile::tempdir().unwrap();
    let Some(engine) = engine(data.path(), &Arc::new(Store::default())) else { return };
    engine.start().await.unwrap();
    let params = serde_json::json!({ "name": "cloud", "type": "webdav", "parameters": { "url": "http://127.0.0.1:1", "bearer_token": TOKEN } });
    assert!(engine.rc().request("config/create").json(&params).send().await.unwrap().status().is_success());
    assert_eq!(engine.rc().list_remotes().await.unwrap(), ["cloud"]);
    assert!(in_no_file(data.path(), TOKEN));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn without_its_password_the_file_is_kept_and_the_remotes_are_lost() {
    let data = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let Some(engine) = engine(data.path(), &store) else { return };
    for replacement in [None, Some("another".to_string())] {
        let _ = std::fs::remove_file(data.path().join("rclone.conf"));
        write_clear(data.path());
        engine.start().await.unwrap();
        engine.stop().await.unwrap();
        *store.password.lock().unwrap() = replacement;

        engine.start().await.unwrap();
        assert!(engine.take_config_lost() && !engine.take_config_lost());
        assert!(engine.rc().list_remotes().await.unwrap().is_empty());
        assert!(data.path().join("rclone.conf.unreadable").exists());
        engine.stop().await.unwrap();
    }
}

#[tokio::test]
async fn a_store_that_fails_changes_nothing() {
    let data = tempfile::tempdir().unwrap();
    let Some(engine) = engine(data.path(), &Arc::new(Store { broken: true, ..Store::default() })) else { return };
    write_clear(data.path());
    let before = std::fs::read(data.path().join("rclone.conf")).unwrap();
    assert!(engine.start().await.unwrap_err().to_string().contains("the store is locked"));
    assert!(matches!(engine.state(), EngineState::Error { .. }));
    assert_eq!(std::fs::read(data.path().join("rclone.conf")).unwrap(), before);
}
