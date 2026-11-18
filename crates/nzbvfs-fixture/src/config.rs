//! The files a fixture writes so nzbvfs can start against the mock: an nzbvfs
//! config pointing at it, and the mock servers' own manifest.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// A provider entry, field-for-field what `atlas::config::UsenetServer` reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerEndpoint {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub ssl: bool,
    pub connections: u32,
    pub priority: i64,
}

impl ServerEndpoint {
    pub fn new(host: &str, port: u16, username: &str, password: &str) -> Self {
        ServerEndpoint {
            host: host.into(),
            port,
            username: username.into(),
            password: password.into(),
            ssl: false,
            connections: 4,
            priority: 1,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsenetConfig {
    pub servers: Vec<ServerEndpoint>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheConfig {
    pub dir: PathBuf,
    pub budget_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FuseConfig {
    pub mountpoint: PathBuf,
    pub complete_dir: PathBuf,
    pub uid: u32,
    pub gid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NzbvfsConfig {
    pub usenet: UsenetConfig,
    pub cache: CacheConfig,
    pub fuse: FuseConfig,
}

/// One mock server the `serve` command should run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSpec {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub missing: Vec<String>,
}

impl Default for ServerSpec {
    fn default() -> Self {
        ServerSpec {
            host: "127.0.0.1".into(),
            port: 11190,
            username: "fixture".into(),
            password: "fixture".into(),
            missing: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerManifest {
    pub servers: Vec<ServerSpec>,
}

pub fn servers_path(root: &Path) -> PathBuf {
    root.join("servers.json")
}

pub fn config_path(root: &Path) -> PathBuf {
    root.join("nzbvfs-config.json")
}

pub fn write_servers(root: &Path, servers: &[ServerSpec]) -> io::Result<PathBuf> {
    let path = servers_path(root);
    let manifest = ServerManifest {
        servers: servers.to_vec(),
    };
    fs::write(&path, serde_json::to_vec_pretty(&manifest)?)?;
    Ok(path)
}

pub fn load_servers(root: &Path) -> io::Result<ServerManifest> {
    Ok(serde_json::from_slice(&fs::read(servers_path(root))?)?)
}

/// Write the nzbvfs config. `root` supplies the cache/mount/complete paths.
pub fn write_nzbvfs_config(root: &Path, servers: Vec<ServerEndpoint>) -> io::Result<PathBuf> {
    let config = NzbvfsConfig {
        usenet: UsenetConfig { servers },
        cache: CacheConfig {
            dir: root.join("cache"),
            budget_bytes: 256 * 1024 * 1024,
        },
        fuse: FuseConfig {
            mountpoint: root.join("mnt"),
            complete_dir: root.join("complete"),
            uid: 1000,
            gid: 1000,
        },
    };
    let path = config_path(root);
    fs::write(&path, serde_json::to_vec_pretty(&config)?)?;
    Ok(path)
}

pub fn load_nzbvfs_config(root: &Path) -> io::Result<NzbvfsConfig> {
    Ok(serde_json::from_slice(&fs::read(config_path(root))?)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_config_round_trips_and_uses_atlas_field_names() {
        let dir = tempfile::tempdir().unwrap();
        write_nzbvfs_config(
            dir.path(),
            vec![ServerEndpoint::new("127.0.0.1", 1234, "u", "p")],
        )
        .unwrap();
        let raw = fs::read(config_path(dir.path())).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        let server = &json["usenet"]["servers"][0];
        for field in [
            "host",
            "port",
            "username",
            "password",
            "ssl",
            "connections",
            "priority",
        ] {
            assert!(server.get(field).is_some(), "missing {field}");
        }
        let loaded = load_nzbvfs_config(dir.path()).unwrap();
        assert_eq!(loaded.usenet.servers[0].port, 1234);
    }
}
