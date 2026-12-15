//! A Restic repository as a HomewrightHQ backup location, through
//! `rustic_core`, which reads and writes the Restic format without the
//! `restic` program (a plugin may not start programs in its sandbox).
//!
//! Each HomewrightHQ backup is one snapshot holding the backup file as
//! `/homewright/<backup_id>.tar`, tagged `homewright`, with the backup's
//! manifest (JSON) as the snapshot's description. So `restic snapshots
//! --tag homewright` lists them, and `restic restore` gets the file back
//! without HomewrightHQ.

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rustic_backend::BackendOptions;
use rustic_core::{
    BackupOptions, ConfigOptions, Credentials, KeyOptions, LsOptions, OpenStatus, PathList, Progress, ProgressBars, ProgressType, PruneOptions, Repository,
    RepositoryOptions, RusticError, RusticProgress, SnapshotOptions,
};
use rustic_core::repofile::SnapshotFile;
use serde_json::Value;

pub const TAG: &str = "homewright";
const DIR_IN_SNAPSHOT: &str = "/homewright";

/// Where the repository is and how to open it, from the config entry.
#[derive(Clone, Debug, Default)]
pub struct Target {
    /// Restic's notation: `rest:https://...`, `s3:https://host/bucket/path`
    /// or a local folder.
    pub repository: String,
    pub password: String,
    /// For `s3:`.
    pub access_key_id: String,
    pub secret_access_key: String,
    pub region: String,
}

#[derive(Debug)]
pub enum Fail {
    /// The password opens no key in the repository.
    Password,
    /// There is no repository there yet.
    NotInitialized,
    /// A kind of repository this plugin cannot use.
    Unsupported(String),
    NotFound,
    Other(String),
}

impl fmt::Display for Fail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Password => f.write_str("wrong repository password"),
            Self::NotInitialized => f.write_str("there is no Restic repository there"),
            Self::Unsupported(m) | Self::Other(m) => f.write_str(m),
            Self::NotFound => f.write_str("no such backup in the repository"),
        }
    }
}

impl From<Box<RusticError>> for Fail {
    fn from(e: Box<RusticError>) -> Self {
        if e.is_incorrect_password() {
            Self::Password
        } else {
            Self::Other(e.display_log().lines().next().unwrap_or("rustic error").to_string())
        }
    }
}

impl From<io::Error> for Fail {
    fn from(e: io::Error) -> Self {
        Self::Other(e.to_string())
    }
}

/// Reports bytes done and the total.
pub type Report = Arc<dyn Fn(u64, u64) + Send + Sync>;

/// Turns rustic's byte progress into [`Report`] calls.
#[derive(Clone)]
struct Bars(Option<Report>);

impl fmt::Debug for Bars {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bars")
    }
}

struct Bytes {
    report: Report,
    done: AtomicU64,
    total: AtomicU64,
}

impl fmt::Debug for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bytes")
    }
}

impl RusticProgress for Bytes {
    fn is_hidden(&self) -> bool {
        false
    }
    fn set_length(&self, len: u64) {
        self.total.store(len, Ordering::Relaxed);
    }
    fn set_title(&self, _title: &str) {}
    fn inc(&self, inc: u64) {
        let done = self.done.fetch_add(inc, Ordering::Relaxed) + inc;
        (self.report)(done, self.total.load(Ordering::Relaxed));
    }
    fn finish(&self) {}
}

impl ProgressBars for Bars {
    fn progress(&self, kind: ProgressType, _prefix: &str) -> Progress {
        match (&self.0, kind) {
            (Some(r), ProgressType::Bytes) => Progress::new(Bytes { report: r.clone(), done: AtomicU64::new(0), total: AtomicU64::new(0) }),
            _ => Progress::hidden(),
        }
    }
}

/// Restic's notation for a repository, as rustic's backend options.
pub fn backend_options(t: &Target) -> Result<BackendOptions, Fail> {
    let r = t.repository.trim();
    let mut options = BTreeMap::new();
    let repository = if let Some(rest) = r.strip_prefix("s3:") {
        // s3:https://host/bucket/path, or s3:host/bucket/path (https)
        let (scheme, rest) = match rest.split_once("://") {
            Some((s, rest)) if s == "http" || s == "https" => (s, rest),
            Some(_) => return Err(Fail::Unsupported("s3: takes http:// or https://".into())),
            None => ("https", rest),
        };
        let mut parts = rest.splitn(3, '/');
        let host = parts.next().filter(|h| !h.is_empty()).ok_or_else(|| Fail::Unsupported("s3: needs a host".into()))?;
        let bucket = parts.next().filter(|b| !b.is_empty()).ok_or_else(|| Fail::Unsupported("s3: needs a bucket after the host".into()))?;
        let root = parts.next().unwrap_or("").trim_matches('/');
        options.insert("endpoint".into(), format!("{scheme}://{host}"));
        options.insert("bucket".into(), bucket.into());
        options.insert("root".into(), format!("/{root}"));
        options.insert("region".into(), Some(t.region.trim()).filter(|r| !r.is_empty()).unwrap_or("us-east-1").into());
        options.insert("access_key_id".into(), t.access_key_id.trim().into());
        options.insert("secret_access_key".into(), t.secret_access_key.trim().into());
        "opendal:s3".to_string()
    } else if r.starts_with("rest:") {
        r.to_string()
    } else if let Some((scheme, _)) = r.split_once(':').filter(|(s, _)| s.len() > 1 && s.chars().all(|c| c.is_ascii_alphanumeric())) {
        // sftp and rclone start other programs; the rest are not wired up yet
        return Err(Fail::Unsupported(format!("{scheme}: repositories are not supported; use rest: or s3:")));
    } else if r.is_empty() {
        return Err(Fail::Unsupported("no repository given".into()));
    } else {
        r.to_string()
    };
    Ok(BackendOptions::default().repository(repository).options(options))
}

/// Rustic's cache, kept out of HomewrightHQ's backups.
fn cache_dir() -> PathBuf {
    crate::data_dir().join("no_backup").join("cache")
}

/// Open the repository; with `create`, make it when there is none.
pub fn open(t: &Target, create: bool, report: Option<Report>) -> Result<Repository<OpenStatus>, Fail> {
    let backends = backend_options(t)?.to_backends()?;
    let opts = RepositoryOptions::default().cache_dir(cache_dir());
    let repo = Repository::new_with_progress(&opts, &backends, Bars(report))?;
    let creds = Credentials::password(&t.password);
    if repo.config_id()?.is_none() {
        if !create {
            return Err(Fail::NotInitialized);
        }
        crate::log("INFO", &format!("creating a new repository at {}", redact(&t.repository)));
        return Ok(repo.init(&creds, &KeyOptions::default(), &ConfigOptions::default())?);
    }
    Ok(repo.open(&creds)?)
}

/// The repository without a password in it, for titles and the log.
pub fn redact(repository: &str) -> String {
    let Some((scheme, rest)) = repository.split_once("://") else { return repository.to_string() };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    match authority.rsplit_once('@') {
        Some((userinfo, host)) => format!("{scheme}://{}@{host}{path}", userinfo.split(':').next().unwrap_or_default()),
        None => repository.to_string(),
    }
}

fn manifest_of(s: &SnapshotFile) -> Option<Value> {
    if !s.tags.contains(TAG) {
        return None;
    }
    let m: Value = serde_json::from_str(s.description.as_deref()?).ok()?;
    m.get("backup_id")?.as_str()?;
    Some(m)
}

fn snapshots_of(repo: &Repository<OpenStatus>, backup_id: &str) -> Result<Vec<SnapshotFile>, Fail> {
    Ok(repo.get_all_snapshots()?.into_iter().filter(|s| manifest_of(s).is_some_and(|m| m["backup_id"] == backup_id)).collect())
}

/// The manifests of the HomewrightHQ backups in the repository, newest
/// snapshot first when one is there twice.
pub fn list(t: &Target) -> Result<Vec<Value>, Fail> {
    let repo = open(t, false, None)?;
    let mut snaps = repo.get_all_snapshots()?;
    snaps.sort_by(|a, b| b.time.cmp(&a.time));
    let mut seen = std::collections::HashSet::new();
    Ok(snaps.iter().filter_map(manifest_of).filter(|m| seen.insert(m["backup_id"].as_str().unwrap_or_default().to_string())).collect())
}

/// Store the backup file at `path` as a snapshot.
pub fn upload(t: &Target, path: &Path, manifest: &Value, report: Report) -> Result<(), Fail> {
    let id = manifest["backup_id"].as_str().ok_or_else(|| Fail::Other("the manifest has no backup_id".into()))?;
    let repo = open(t, true, Some(report))?.to_indexed_ids()?;
    let opts = BackupOptions::default().as_path(PathBuf::from(format!("{DIR_IN_SNAPSHOT}/{id}.tar")));
    let source = PathList::from_string(&path.to_string_lossy())?.sanitize().map_err(|e| Fail::Other(e.to_string()))?;
    let snap = SnapshotOptions::default().description(manifest.to_string()).add_tags(TAG)?.to_snapshot()?;
    let snap = repo.backup(&opts, &source, snap)?;
    crate::log("INFO", &format!("backup {id} saved as snapshot {}", snap.id));
    Ok(())
}

/// Counts what goes through, for the progress of a download.
struct Counting<W: Write> {
    inner: W,
    done: u64,
    total: u64,
    report: Report,
}

impl<W: Write> Write for Counting<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.done += n as u64;
        (self.report)(self.done, self.total);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Write the backup `backup_id` to `path`.
pub fn download(t: &Target, backup_id: &str, path: &Path, report: Report) -> Result<(), Fail> {
    let repo = open(t, false, None)?;
    let snap = snapshots_of(&repo, backup_id)?.into_iter().max_by(|a, b| a.time.cmp(&b.time)).ok_or(Fail::NotFound)?;
    let repo = repo.to_indexed()?;
    // the snapshot holds the one file; take it whatever it is called
    let root = repo.node_from_snapshot_and_path(&snap, "")?;
    let opts = LsOptions::default().recursive(true);
    let node = repo
        .ls(&root, &opts)?
        .filter_map(Result::ok)
        .map(|(_, n)| n)
        .find(|n| n.is_file())
        .ok_or_else(|| Fail::Other(format!("snapshot {} holds no file", snap.id)))?;
    let out = io::BufWriter::with_capacity(1 << 20, std::fs::File::create(path)?);
    let mut w = Counting { inner: out, done: 0, total: node.meta.size, report };
    repo.dump(&node, &mut w)?;
    w.flush()?;
    Ok(())
}

/// Forget the snapshots of `backup_id`. Its data is freed by [`prune`].
pub fn delete(t: &Target, backup_id: &str) -> Result<(), Fail> {
    let repo = open(t, false, None)?;
    let ids: Vec<_> = snapshots_of(&repo, backup_id)?.iter().map(|s| s.id).collect();
    if ids.is_empty() {
        return Err(Fail::NotFound);
    }
    repo.delete_snapshots(&ids)?;
    Ok(())
}

/// Remove the data no snapshot uses any more.
pub fn prune(t: &Target) -> Result<(), Fail> {
    let repo = open(t, false, None)?.to_indexed_ids()?;
    let opts = PruneOptions::default();
    let plan = repo.prune_plan(&opts)?;
    repo.prune(&opts, plan)?;
    Ok(())
}
