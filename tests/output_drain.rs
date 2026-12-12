//! rcd's stdout/stderr are piped to us. If nothing reads them, the pipe fills and every rclone
//! goroutine that logs blocks in write(2): jobs then report `finished:false` forever and ignore
//! `job/stop` (Corylus cor-cqi). The daemon's output must be consumed for as long as it runs.

use std::time::{Duration, Instant};

use rust_rclone::{EngineConfig, RcloneEngine};

#[tokio::test]
async fn a_daemon_that_logs_a_lot_is_not_blocked_by_its_own_output() {
    let tmp = tempfile::tempdir().unwrap();
    let name = if cfg!(windows) { "rclone.exe" } else { "rclone" };
    std::fs::create_dir_all(tmp.path().join("bin")).unwrap();
    std::fs::copy(env!("CARGO_BIN_EXE_fake-rclone"), tmp.path().join("bin").join(name)).unwrap();
    std::fs::write(tmp.path().join("version.json"), r#"{"rclone_version":"test","sha256":""}"#).unwrap();
    let mut cfg = EngineConfig::new(tmp.path(), "test", "https://unused", "");
    cfg.startup_timeout = Duration::from_secs(1);

    let engine = RcloneEngine::new(cfg);
    let _ = engine.start().await; // the fake never answers the health check; only its logging matters

    let marker = tmp.path().join("fake-rclone-done");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !marker.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let done = marker.exists();
    let _ = engine.stop().await;
    assert!(done, "the daemon blocked writing its log: nobody reads its stderr pipe");
}
