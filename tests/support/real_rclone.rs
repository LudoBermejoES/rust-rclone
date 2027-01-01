//! The rclone of this computer, for the tests that need a real one.

use std::path::{Path, PathBuf};

use rust_rclone::EngineConfig;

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
pub fn data_dir_with_rclone(dir: &Path) -> Option<EngineConfig> {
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
