//! rcd lives as long as its host, so whatever a run leaves behind adds up.
//!
//! These run a real rclone, from PATH or where Corylus installs it; without
//! one, each test says loudly that it did not run.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rust_rclone::{EngineConfig, JobStatus, RcClient, RcloneEngine};

const BIN: &str = if cfg!(windows) { "rclone.exe" } else { "rclone" };

fn installed_rclone() -> Option<PathBuf> {
    if let Ok(p) = which::which("rclone") {
        return Some(p);
    }
    let base = if cfg!(windows) {
        PathBuf::from(std::env::var_os("APPDATA")?)
    } else {
        PathBuf::from(std::env::var_os("HOME")?).join("Library").join("Application Support")
    };
    Some(base.join("com.corylus.app").join("rclone").join("bin").join(BIN)).filter(|p| p.exists())
}

/// A data dir holding a link to (or copy of) the installed rclone.
fn data_dir_with_rclone(dir: &Path) -> Option<EngineConfig> {
    // Homebrew's rclone is a symlink into the Cellar, and a hard link to a
    // symlink is another symlink with the same relative target: dangling once
    // it sits in a temp dir. Resolve it so the link points at the real binary.
    let src = installed_rclone()?.canonicalize().ok()?;
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).ok()?;
    let dst = bin.join(BIN);
    std::fs::hard_link(&src, &dst).or_else(|_| std::fs::copy(&src, &dst).map(|_| ())).ok()?;
    std::fs::write(dir.join("version.json"), r#"{"rclone_version":"test","sha256":""}"#).ok()?;
    Some(EngineConfig::new(dir, "test", "https://unused", ""))
}

/// rclone's debug pages answer only to GET.
async fn debug_page(rc: &RcClient, page: &str) -> String {
    let mut req = rc.request(&format!("debug/pprof/{page}")).build().unwrap();
    *req.method_mut() = reqwest::Method::GET;
    let resp = reqwest::Client::new().execute(req).await.unwrap();
    assert!(resp.status().is_success(), "{}", resp.status());
    resp.text().await.unwrap()
}

async fn goroutines(rc: &RcClient) -> usize {
    let text = debug_page(rc, "goroutine?debug=1").await;
    let total = text.lines().next().and_then(|l| l.rsplit(' ').next()).unwrap();
    total.parse().unwrap()
}

async fn bisync(rc: &RcClient, a: &Path, b: &Path, work: &Path, resync: bool) -> JobStatus {
    let job = rc
        .bisync_async(
            &a.to_string_lossy(),
            &b.to_string_lossy(),
            resync,
            false,
            Some(50),
            vec![],
            Some(&work.to_string_lossy()),
            None,
        )
        .await
        .unwrap();
    rc.wait_for_job(job, Duration::from_millis(20), Duration::from_secs(30)).await.unwrap()
}

#[tokio::test]
async fn repeated_syncs_leave_nothing_running() {
    let data = tempfile::tempdir().unwrap();
    let Some(cfg) = data_dir_with_rclone(data.path()) else {
        eprintln!("\n=== SKIPPED (no rclone): this test did NOT run ===\n");
        return;
    };
    let engine = RcloneEngine::new(cfg);
    engine.start().await.expect("start");
    let rc = engine.rc();
    let (a, b, work) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    for i in 0..5 {
        std::fs::write(a.path().join(format!("{i}.md")), format!("chapter {i}")).unwrap();
    }
    let (from, to) = (a.path().to_string_lossy().to_string(), b.path().to_string_lossy().to_string());

    assert!(bisync(&rc, a.path(), b.path(), work.path(), true).await.is_ok());
    rc.copy_file(&from, "0.md", &to, "layout.json").await.unwrap();
    let before = goroutines(&rc).await;

    for i in 0..20 {
        // Every other run has nothing to transfer: that kind leaves a ticker too.
        if i % 2 == 0 {
            std::fs::write(a.path().join("0.md"), "x".repeat(i + 1)).unwrap();
        }
        let status = bisync(&rc, a.path(), b.path(), work.path(), false).await;
        assert!(status.is_ok(), "run {i}: {}", status.error);
        rc.copy_file(&from, "0.md", &to, "layout.json").await.unwrap();
        // A file that is not there, as when a remote has no layout yet.
        let _ = rc.copy_file(&from, "missing.json", &to, "missing.json").await;
    }
    let after = goroutines(&rc).await;
    let _ = engine.stop().await;
    // Idle HTTP connections come and go; one leaked goroutine per run is 20.
    assert!(after <= before + 8, "goroutines went from {before} to {after} in 20 syncs");
}

/// Runs of one project share a stats group, and rclone refuses to delete while
/// that group holds an error.
#[cfg(unix)]
#[tokio::test]
async fn an_earlier_error_does_not_block_deletions() {
    use std::os::unix::fs::PermissionsExt;
    let data = tempfile::tempdir().unwrap();
    let Some(cfg) = data_dir_with_rclone(data.path()) else {
        eprintln!("\n=== SKIPPED (no rclone): this test did NOT run ===\n");
        return;
    };
    let engine = RcloneEngine::new(cfg);
    engine.start().await.expect("start");
    let rc = engine.rc();
    let (a, b, work) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    for i in 0..5 {
        std::fs::write(a.path().join(format!("{i}.md")), format!("chapter {i}")).unwrap();
    }
    assert!(bisync(&rc, a.path(), b.path(), work.path(), true).await.is_ok());

    // Leave an error in the group with a copy that cannot be read. A failed
    // bisync would do it too, but rclone 1.74 then also wants a resync.
    let other = tempfile::tempdir().unwrap();
    let locked = other.path().join("locked.md");
    std::fs::write(&locked, "unreadable").unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    let group = format!("corylus/bisync/{}", a.path().to_string_lossy());
    let post = |cmd: &str, body: serde_json::Value| rc.request(cmd).json(&body).send();
    let copy = serde_json::json!({
        "srcFs": other.path(), "srcRemote": "locked.md",
        "dstFs": other.path(), "dstRemote": "copy.md", "_group": group,
    });
    assert!(!post("operations/copyfile", copy).await.unwrap().status().is_success());
    let stats: serde_json::Value =
        post("core/stats", serde_json::json!({ "group": group })).await.unwrap().json().await.unwrap();
    assert!(stats["errors"].as_u64().unwrap() > 0, "the group should hold an error: {stats}");

    std::fs::remove_file(a.path().join("4.md")).unwrap();
    let next = bisync(&rc, a.path(), b.path(), work.path(), false).await;
    let _ = engine.stop().await;
    assert!(next.is_ok(), "{}", next.error);
    assert!(!b.path().join("4.md").exists(), "the deletion did not reach the other side");
}
