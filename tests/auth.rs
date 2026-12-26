//! rcd answers only to the host that started it.
//!
//! Runs a real rclone, from PATH or where Corylus installs it; without one, the
//! test says loudly that it did not run.

use std::path::{Path, PathBuf};

use rust_rclone::{EngineConfig, RcClient, RcloneEngine};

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

#[tokio::test]
async fn rcd_refuses_requests_without_the_password_and_does_not_show_it() {
    let data = tempfile::tempdir().unwrap();
    let Some(cfg) = data_dir_with_rclone(data.path()) else {
        eprintln!("\n=== SKIPPED (no rclone): this test did NOT run ===\n");
        return;
    };
    let engine = RcloneEngine::new(cfg);
    engine.start().await.expect("start");
    let port = engine.bound_port().unwrap();
    let http = reqwest::Client::new();
    // `config/dump` returns the cloud tokens, `core/quit` stops sync.
    for cmd in ["rc/noop", "config/dump", "core/quit", "debug/pprof/cmdline"] {
        let url = format!("http://127.0.0.1:{port}/{cmd}");
        for req in [http.post(&url), http.post(&url).basic_auth("corylus", Some(""))] {
            assert_eq!(req.send().await.unwrap().status(), 401, "{cmd}");
        }
    }
    let rc = engine.rc();
    assert!(rc.request("config/dump").send().await.unwrap().status().is_success());

    let args = debug_page(&rc, "cmdline").await;
    assert!(args.contains("rcd") && !args.contains("no-auth") && !args.contains("rc-pass"), "{args}");
    engine.stop().await.unwrap();
    assert!(http.post(format!("http://127.0.0.1:{port}/rc/noop")).send().await.is_err(), "still running");
}
