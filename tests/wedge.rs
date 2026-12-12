//! Real rclone, undrained pipe (cor-cqi): with rcd's output unread, a job that logs enough
//! stops making progress. Run with `cargo test --test wedge -- --ignored --nocapture`; needs
//! Corylus's installed rclone (or one on PATH). Passes only while rcd's output is drained.

use std::time::Duration;

use rust_rclone::{EngineConfig, RcloneEngine};

fn installed_rclone() -> Option<std::path::PathBuf> {
    let appdata = std::env::var_os("APPDATA").map(std::path::PathBuf::from)?;
    let bin = appdata.join("com.corylus.app/rclone/bin/rclone.exe");
    bin.exists().then_some(bin).or_else(|| which::which("rclone").ok())
}

#[tokio::test]
#[ignore]
async fn a_chatty_job_finishes_with_rcd_output_drained() {
    let Some(bin) = installed_rclone() else {
        eprintln!("skipping: no rclone");
        return;
    };
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(tmp.path().join("bin")).unwrap();
    let name = if cfg!(windows) { "rclone.exe" } else { "rclone" };
    std::fs::copy(&bin, tmp.path().join("bin").join(name)).unwrap();
    std::fs::write(tmp.path().join("version.json"), r#"{"rclone_version":"test","sha256":""}"#).unwrap();
    let engine = RcloneEngine::new(EngineConfig::new(tmp.path(), "test", "https://unused", ""));
    engine.start().await.expect("start");
    let port = engine.bound_port().unwrap();

    let http = reqwest::Client::new();
    let r = http
        .post(format!("http://127.0.0.1:{port}/options/set"))
        .json(&serde_json::json!({"main": {"LogLevel": "DEBUG"}}))
        .send()
        .await
        .unwrap();
    eprintln!("options/set -> {}", r.status());

    let (src, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    for i in 0..3000 {
        std::fs::write(src.path().join(format!("file-with-a-longish-name-{i:05}.txt")), b"x").unwrap();
    }
    let rc = engine.rc();
    let jobid = rc
        .copy_async(&src.path().to_string_lossy(), &dst.path().to_string_lossy(), vec![])
        .await
        .unwrap();
    let res = rc.wait_for_job(jobid, Duration::from_millis(500), Duration::from_secs(30)).await;
    let copied = std::fs::read_dir(dst.path()).unwrap().count();
    eprintln!("wait_for_job: {:?}; copied {copied}/3000", res.as_ref().map(|s| s.finished));
    if res.is_err() {
        let _ = rc.job_stop(jobid).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        eprintln!("after job/stop: {:?}", rc.job_status(jobid).await.map(|s| s.finished));
    }
    let _ = engine.stop().await;
    assert!(res.is_ok(), "job did not finish: rcd is blocked on its own log output");
}
