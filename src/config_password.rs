//! Encryption of `rclone.conf`, which holds the cloud tokens. rclone encrypts
//! the file; the host keeps the password outside the data dir.

use std::path::Path;

use tracing::{info, warn};

use crate::client::RcClient;
use crate::error::{Error, Result};

/// Where the host keeps the password of `rclone.conf`. Both calls may block.
pub trait ConfigPasswordStore: Send + Sync {
    /// `None` only when there is certainly no password; a store that cannot
    /// answer is an error.
    fn get(&self) -> std::io::Result<Option<String>>;
    fn set(&self, password: &str) -> std::io::Result<()>;
}

/// The first line rclone writes in an encrypted file, after its comment.
const ENCRYPTED: &str = "RCLONE_ENCRYPT_V";
/// A remote made and deleted only so that rclone saves the file.
const SAVE_REMOTE: &str = "corylus-convert";

fn is_encrypted(conf: &Path) -> std::io::Result<bool> {
    match std::fs::read_to_string(conf) {
        Ok(text) => Ok(text.lines().any(|l| l.starts_with(ENCRYPTED))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn set_aside(conf: &Path) -> Result<()> {
    std::fs::rename(conf, conf.with_extension("conf.unreadable"))?;
    Ok(())
}

/// Open the configuration for the daemon behind `rc`, encrypting it if it is not.
///
/// Returns `true` when the file could not be decrypted, because its password is
/// gone or belongs to another file. It is then kept beside the new, empty one,
/// and the remotes have to be connected again.
pub(crate) async fn unlock(rc: &RcClient, conf: &Path, password: Option<String>, new_password: impl AsyncFnOnce() -> Result<String>) -> Result<bool> {
    let mut lost = false;
    let password = match password {
        Some(password) => password,
        None => {
            let password = new_password().await?;
            // After the store has the new one: if it fails, nothing has changed.
            if is_encrypted(conf)? {
                warn!("rclone.conf is encrypted and its password is not in the store");
                set_aside(conf)?;
                lost = true;
            }
            password
        }
    };
    rc.config_unlock(&password).await?;
    if is_encrypted(conf)? {
        // `config/unlock` accepts any password; only reading the file tells.
        match rc.list_remotes().await {
            Ok(remotes) => {
                if remotes.iter().any(|r| r == SAVE_REMOTE) {
                    rc.config_delete(SAVE_REMOTE).await?;
                }
                return Ok(false);
            }
            Err(Error::Rc(e)) if e.contains("unable to decrypt") => {
                warn!("rclone.conf is encrypted with another password");
                set_aside(conf)?;
                rc.config_unlock(&password).await?;
                lost = true;
            }
            Err(e) => return Err(e),
        }
    }
    rc.config_create_local(SAVE_REMOTE).await?;
    rc.config_delete(SAVE_REMOTE).await?;
    if !is_encrypted(conf)? {
        return Err(Error::Provision("rclone did not encrypt its configuration".into()));
    }
    info!("rclone.conf is encrypted");
    Ok(lost)
}
