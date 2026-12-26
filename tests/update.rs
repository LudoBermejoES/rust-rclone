//! Replacing an rclone that is not the pinned version. No real rclone and no
//! network: a local server hands out the archive.

use std::io::Write;
use std::path::Path;

use rust_rclone::{EngineConfig, RcloneEngine};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const BIN: &str = if cfg!(windows) { "rclone.exe" } else { "rclone" };

fn archive(program: &[u8]) -> Vec<u8> {
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    zip.start_file(format!("rclone-v2/{BIN}"), options).unwrap();
    zip.write_all(program).unwrap();
    zip.finish().unwrap().into_inner()
}

/// Serve `body` to every request and return the URL. With `cut`, close the
/// connection half way.
async fn serve(body: Vec<u8>, cut: bool) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/rclone.zip", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            let _ = s.read(&mut [0u8; 4096]).await;
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", body.len());
            let _ = s.write_all(head.as_bytes()).await;
            let end = if cut { body.len() / 2 } else { body.len() };
            let _ = s.write_all(&body[..end]).await;
        }
    });
    url
}

fn install(dir: &Path, version: &str) {
    std::fs::create_dir_all(dir.join("bin")).unwrap();
    std::fs::write(dir.join("bin").join(BIN), b"old program").unwrap();
    std::fs::write(dir.join("version.json"), format!(r#"{{"rclone_version":"{version}","sha256":""}}"#)).unwrap();
}

fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = [dir.to_path_buf(), dir.join("bin")]
        .iter()
        .flat_map(|d| std::fs::read_dir(d).unwrap())
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn an_earlier_version_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    install(dir.path(), "v1");
    let zip = archive(b"new program");
    let sha = hex::encode(Sha256::digest(&zip));
    let engine = RcloneEngine::new(EngineConfig::new(dir.path(), "v2", serve(zip, false).await, sha));
    assert!(engine.has_binary() && !engine.is_installed());

    // Neither program can run, so only the start fails.
    let _ = engine.update_and_start(|_| {}).await;
    assert!(engine.is_installed());
    assert_eq!(std::fs::read(dir.path().join("bin").join(BIN)).unwrap(), b"new program");
    assert_eq!(files(dir.path()), ["bin", BIN, "version.json"]);
}

#[tokio::test]
async fn a_failed_download_leaves_the_earlier_version_in_place() {
    let zip = archive(b"new program");
    let sha = hex::encode(Sha256::digest(&zip));
    let cases = [
        ("no server", "http://127.0.0.1:9/rclone.zip".to_string(), sha.clone()),
        ("cut half way", serve(zip.clone(), true).await, sha),
        ("wrong checksum", serve(zip, false).await, "00".to_string()),
    ];
    for (case, url, sha) in cases {
        let dir = tempfile::tempdir().unwrap();
        install(dir.path(), "v1");
        let engine = RcloneEngine::new(EngineConfig::new(dir.path(), "v2", url, sha));
        assert!(engine.provision(|_| {}).await.is_err(), "{case}");
        assert!(engine.has_binary() && !engine.is_installed(), "{case}");
        assert_eq!(std::fs::read(dir.path().join("bin").join(BIN)).unwrap(), b"old program", "{case}");
        assert_eq!(files(dir.path()), ["bin", BIN, "version.json"], "{case}");
    }
}

#[tokio::test]
async fn nothing_is_downloaded_when_there_is_no_rclone() {
    let dir = tempfile::tempdir().unwrap();
    let zip = archive(b"new program");
    let engine = RcloneEngine::new(EngineConfig::new(dir.path(), "v2", serve(zip, false).await, ""));
    assert!(engine.update_and_start(|_| {}).await.is_err());
    assert!(!engine.has_binary());
}

/// The update fails and the rclone already there keeps syncing.
#[tokio::test]
async fn the_earlier_version_starts_when_the_update_fails() {
    let Ok(real) = which::which("rclone") else {
        eprintln!("\n=== SKIPPED (no rclone on PATH): this test did NOT run ===\n");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    install(dir.path(), "v1");
    std::fs::copy(real.canonicalize().unwrap(), dir.path().join("bin").join(BIN)).unwrap();
    let engine = RcloneEngine::new(EngineConfig::new(dir.path(), "v2", "http://127.0.0.1:9/rclone.zip", ""));
    engine.update_and_start(|_| {}).await.expect("the installed rclone should start");
    assert!(engine.is_ready());
    engine.stop().await.unwrap();
}
