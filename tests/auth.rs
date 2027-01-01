//! rcd answers only to the host that started it.
//!
//! Runs a real rclone, from PATH or where Corylus installs it; without one, the
//! test says loudly that it did not run.

use rust_rclone::{RcClient, RcloneEngine};

#[path = "support/real_rclone.rs"]
mod real_rclone;
use real_rclone::data_dir_with_rclone;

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
