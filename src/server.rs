//! A Restic REST server on the HomewrightHQ machine, so other computers can
//! back up to it with `restic -r rest:http://user:password@host:port/<name>`.
//!
//! It speaks the protocol of Restic's `rest-server` (version 1 and 2 of the
//! listing): each path below the root is a repository, created by `restic
//! init`. The files are kept in `data/no_backup/rest/`, which HomewrightHQ
//! leaves out of its own backups.
//!
//! - Basic auth with one user per server.
//! - Every file but `config` is named after the SHA-256 of its content;
//!   an upload whose content does not match is refused.
//! - A file is never overwritten. In append-only mode nothing can be
//!   deleted either, except locks, so a computer that is taken over cannot
//!   destroy its own backups.

use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::SystemTime;

use base64::Engine;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tiny_http::{Header, Method, Request, Response, StatusCode};

const TYPES: [&str; 5] = ["data", "keys", "locks", "snapshots", "index"];
const V2: &str = "application/vnd.x.restic.rest.v2";

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub username: String,
    pub password: String,
    pub append_only: bool,
    pub root: PathBuf,
}

/// What the server has received, for the sensors.
#[derive(Default)]
pub struct Activity {
    /// Unix time of the last snapshot saved, and its repository.
    pub last_snapshot: Mutex<Option<(u64, String)>>,
    pub requests: AtomicU64,
}

pub struct Server {
    http: Arc<tiny_http::Server>,
    thread: Option<JoinHandle<()>>,
    pub activity: Arc<Activity>,
}

impl Server {
    pub fn start(cfg: Config) -> Result<Self, String> {
        fs::create_dir_all(&cfg.root).map_err(|e| format!("{}: {e}", cfg.root.display()))?;
        let http = Arc::new(tiny_http::Server::http(("0.0.0.0", cfg.port)).map_err(|e| format!("port {}: {e}", cfg.port))?);
        let activity = Arc::new(Activity::default());
        let (h, a) = (http.clone(), activity.clone());
        let cfg = Arc::new(cfg);
        let thread = std::thread::spawn(move || {
            for req in h.incoming_requests() {
                let (cfg, a) = (cfg.clone(), a.clone());
                // restic opens several connections; each request on its own thread
                std::thread::spawn(move || handle(&cfg, &a, req));
            }
        });
        Ok(Self { http, thread: Some(thread), activity })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.http.unblock();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn header(name: &str, value: &str) -> Header {
    Header::from_bytes(name.as_bytes(), value.as_bytes()).expect("valid header")
}

fn status(code: u16) -> Response<io::Empty> {
    Response::new(StatusCode(code), vec![], io::empty(), Some(0), None)
}

fn text(code: u16, msg: &str) -> Response<io::Cursor<Vec<u8>>> {
    Response::from_string(msg).with_status_code(code)
}

fn authorized(cfg: &Config, req: &Request) -> bool {
    let Some(h) = req.headers().iter().find(|h| h.field.equiv("Authorization")) else { return false };
    let Some(b64) = h.value.as_str().strip_prefix("Basic ") else { return false };
    let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64.trim()) else { return false };
    let expected = format!("{}:{}", cfg.username, cfg.password);
    // the same time whatever the input
    raw.len() == expected.len() && raw.iter().zip(expected.bytes()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
}

fn is_hex_name(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// A repository's folder from the path's segments: plain names only.
fn repo_dir(root: &Path, segments: &[&str]) -> Option<PathBuf> {
    if segments.len() > 8 {
        return None;
    }
    let mut p = root.to_path_buf();
    for s in segments {
        let ok = !s.is_empty() && s.len() <= 64 && !s.starts_with('.') && s.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
        if !ok {
            return None;
        }
        p.push(s);
    }
    Some(p)
}

fn object_path(repo: &Path, kind: &str, name: &str) -> PathBuf {
    match kind {
        "data" => repo.join("data").join(&name[..2]).join(name),
        _ => repo.join(kind).join(name),
    }
}

/// What a request is about.
enum Target {
    /// `POST /<repo>/?create=true`
    Repo(PathBuf),
    Config(PathBuf),
    List(PathBuf, &'static str),
    Object(PathBuf, &'static str, String),
}

fn route(root: &Path, path: &str, create: bool) -> Option<Target> {
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let n = segs.len();
    let kind = |s: &str| TYPES.iter().copied().find(|t| *t == s);
    if n >= 1 && segs[n - 1] == "config" {
        return Some(Target::Config(repo_dir(root, &segs[..n - 1])?));
    }
    if n >= 2 && is_hex_name(segs[n - 1]) {
        if let Some(k) = kind(segs[n - 2]) {
            return Some(Target::Object(repo_dir(root, &segs[..n - 2])?, k, segs[n - 1].to_string()));
        }
    }
    if n >= 1 && !create {
        if let Some(k) = kind(segs[n - 1]) {
            return Some(Target::List(repo_dir(root, &segs[..n - 1])?, k));
        }
    }
    Some(Target::Repo(repo_dir(root, &segs)?))
}

fn handle(cfg: &Config, activity: &Activity, req: Request) {
    activity.requests.fetch_add(1, Ordering::Relaxed);
    if !authorized(cfg, &req) {
        let _ = req.respond(text(401, "unauthorized").with_header(header("WWW-Authenticate", "Basic realm=\"restic\"")));
        return;
    }
    let url = req.url().to_string();
    let (path, query) = url.split_once('?').unwrap_or((&url, ""));
    let create = query.split('&').any(|q| q == "create=true");
    let Some(target) = route(&cfg.root, path, create) else {
        let _ = req.respond(text(400, "invalid path"));
        return;
    };
    let method = req.method().clone();
    let r = match (method, target) {
        (Method::Post, Target::Repo(dir)) if create => match create_repo(&dir) {
            Ok(()) => respond(req, status(200)),
            Err(e) => Err(Box::new((req, e))),
        },
        (Method::Head | Method::Get, Target::Config(dir)) => {
            let head = *req.method() == Method::Head;
            send_file(req, &dir.join("config"), head)
        }
        (Method::Post, Target::Config(dir)) => {
            if !dir.is_dir() {
                respond(req, text(404, "no repository; run restic init"))
            } else {
                save(cfg, req, &dir.join("config"), None)
            }
        }
        (Method::Get, Target::List(dir, kind)) => list(req, &dir, kind),
        (Method::Head | Method::Get, Target::Object(dir, kind, name)) => {
            let head = *req.method() == Method::Head;
            send_file(req, &object_path(&dir, kind, &name), head)
        }
        (Method::Post, Target::Object(dir, kind, name)) => {
            if !dir.join(kind).is_dir() {
                respond(req, text(404, "no repository; run restic init"))
            } else {
                let saved = save(cfg, req, &object_path(&dir, kind, &name), Some(&name));
                if saved.is_ok() && kind == "snapshots" {
                    let repo = dir.strip_prefix(&cfg.root).map(|p| p.to_string_lossy().replace('\\', "/")).unwrap_or_default();
                    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
                    *activity.last_snapshot.lock().unwrap() = Some((now, if repo.is_empty() { "/".into() } else { repo }));
                }
                saved
            }
        }
        (Method::Delete, Target::Object(dir, kind, name)) => {
            if cfg.append_only && kind != "locks" {
                respond(req, text(403, "append-only: only locks can be deleted"))
            } else {
                match fs::remove_file(object_path(&dir, kind, &name)) {
                    Ok(()) => respond(req, status(200)),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => respond(req, status(404)),
                    Err(e) => Err(Box::new((req, e))),
                }
            }
        }
        _ => respond(req, text(405, "method not allowed")),
    };
    if let Err(b) = r {
        let (req, e) = *b;
        crate::log("WARN", &format!("{url}: {e}"));
        let _ = req.respond(text(500, &e.to_string()));
    }
}

/// The request back with the error, to answer it with a 500.
type Handled = Result<(), Box<(Request, io::Error)>>;

fn respond<R: Read>(req: Request, resp: Response<R>) -> Handled {
    let _ = req.respond(resp);
    Ok(())
}

fn create_repo(dir: &Path) -> io::Result<()> {
    for t in TYPES {
        fs::create_dir_all(dir.join(t))?;
    }
    for i in 0..=255u8 {
        fs::create_dir_all(dir.join("data").join(format!("{i:02x}")))?;
    }
    Ok(())
}

/// `bytes=a-b` or `bytes=a-` within `len`, as (start, length).
fn range(req: &Request, len: u64) -> Option<Result<(u64, u64), ()>> {
    let h = req.headers().iter().find(|h| h.field.equiv("Range"))?;
    let spec = h.value.as_str().strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    let parsed = (|| {
        if a.is_empty() {
            // the last b bytes
            let n: u64 = b.parse().ok()?;
            let n = n.min(len);
            return Some((len - n, n));
        }
        let start: u64 = a.parse().ok()?;
        let end: u64 = if b.is_empty() { len.checked_sub(1)? } else { b.parse::<u64>().ok()?.min(len.checked_sub(1)?) };
        (start <= end).then_some((start, end - start + 1))
    })();
    Some(parsed.ok_or(()))
}

fn send_file(req: Request, path: &Path, head: bool) -> Handled {
    let mut f = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return respond(req, status(404)),
        Err(e) => return Err(Box::new((req, e))),
    };
    let len = match f.metadata() {
        Ok(m) => m.len(),
        Err(e) => return Err(Box::new((req, e))),
    };
    let octet = header("Content-Type", "application/octet-stream");
    let (code, start, n) = match range(&req, len) {
        None => (200, 0, len),
        Some(Ok((s, n))) => (206, s, n),
        Some(Err(())) => return respond(req, status(416).with_header(header("Content-Range", &format!("bytes */{len}")))),
    };
    if head {
        // tiny_http sets Content-Length from the given length; the body stays empty for HEAD
        let resp = Response::new(StatusCode(code), vec![octet], io::empty(), Some(n as usize), None).with_chunked_threshold(usize::MAX);
        return respond(req, resp);
    }
    if let Err(e) = f.seek(SeekFrom::Start(start)) {
        return Err(Box::new((req, e)));
    }
    // restic checks Content-Length, which tiny_http leaves out of chunked responses (from 32 KiB)
    let mut resp = Response::new(StatusCode(code), vec![octet], f.take(n), Some(n as usize), None).with_chunked_threshold(usize::MAX);
    if code == 206 {
        resp.add_header(header("Content-Range", &format!("bytes {start}-{}/{len}", start + n - 1)));
    }
    respond(req, resp)
}

fn list(req: Request, dir: &Path, kind: &str) -> Handled {
    if !dir.join("config").exists() && !dir.join("keys").is_dir() {
        return respond(req, status(404));
    }
    let v2 = req.headers().iter().any(|h| h.field.equiv("Accept") && h.value.as_str().contains(V2));
    let mut files: Vec<(String, u64)> = vec![];
    let mut add = |d: &Path| {
        for e in fs::read_dir(d).into_iter().flatten().flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if is_hex_name(&name) {
                files.push((name, e.metadata().map(|m| m.len()).unwrap_or(0)));
            }
        }
    };
    if kind == "data" {
        for sub in fs::read_dir(dir.join("data")).into_iter().flatten().flatten() {
            if sub.path().is_dir() {
                add(&sub.path());
            }
        }
    } else {
        add(&dir.join(kind));
    }
    files.sort();
    let (body, ctype) = if v2 {
        (Value::Array(files.iter().map(|(n, s)| json!({ "name": n, "size": s })).collect()), V2)
    } else {
        (Value::Array(files.iter().map(|(n, _)| json!(n)).collect()), "application/vnd.x.restic.rest.v1")
    };
    respond(req, Response::from_string(body.to_string()).with_header(header("Content-Type", ctype)))
}

/// Write the request's body to `dest`, never over an existing file (except
/// `config` outside append-only mode). With `hash`, the content's SHA-256
/// must be that name.
fn save(cfg: &Config, mut req: Request, dest: &Path, hash: Option<&str>) -> Handled {
    let Some(dir) = dest.parent() else { return respond(req, status(400)) };
    if dest.exists() && (hash.is_some() || cfg.append_only) {
        return respond(req, text(403, "file exists"));
    }
    if let Err(e) = fs::create_dir_all(dir) {
        return Err(Box::new((req, e)));
    }
    static N: AtomicU64 = AtomicU64::new(0);
    let tmp = dir.join(format!(".{}.{}.tmp", dest.file_name().unwrap_or_default().to_string_lossy(), N.fetch_add(1, Ordering::Relaxed)));
    let written = (|| -> io::Result<String> {
        let mut out = io::BufWriter::new(File::create(&tmp)?);
        let mut sha = Sha256::new();
        let mut buf = vec![0u8; 1 << 16];
        let body = req.as_reader();
        loop {
            let n = body.read(&mut buf)?;
            if n == 0 {
                break;
            }
            sha.update(&buf[..n]);
            out.write_all(&buf[..n])?;
        }
        out.into_inner().map_err(|e| e.into_error())?.sync_all()?;
        Ok(hex(&sha.finalize()))
    })();
    let result = match written {
        Err(e) => Err(e),
        Ok(sum) if hash.is_some_and(|h| h != sum) => {
            let _ = fs::remove_file(&tmp);
            return respond(req, text(400, "the content does not match its name"));
        }
        // a link fails when the file exists, so two uploads cannot both win
        Ok(_) if hash.is_some() || cfg.append_only => fs::hard_link(&tmp, dest).or_else(|e| match e.kind() {
            io::ErrorKind::AlreadyExists => Ok(()),
            // a file system without links
            _ if !dest.exists() => fs::rename(&tmp, dest),
            _ => Err(e),
        }),
        Ok(_) => fs::rename(&tmp, dest),
    };
    let _ = fs::remove_file(&tmp);
    match result {
        Ok(()) => respond(req, status(200)),
        Err(e) => Err(Box::new((req, e))),
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Repositories under `root` and the bytes they hold.
pub fn usage(root: &Path) -> (Vec<String>, u64) {
    fn size(p: &Path) -> u64 {
        fs::read_dir(p)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| match e.file_type() {
                Ok(t) if t.is_dir() => size(&e.path()),
                Ok(_) => e.metadata().map(|m| m.len()).unwrap_or(0),
                Err(_) => 0,
            })
            .sum()
    }
    fn find(root: &Path, p: &Path, depth: usize, out: &mut Vec<String>) {
        if p.join("config").is_file() {
            let name = p.strip_prefix(root).map(|r| r.to_string_lossy().replace('\\', "/")).unwrap_or_default();
            out.push(if name.is_empty() { "/".into() } else { name });
            return;
        }
        if depth < 8 {
            for e in fs::read_dir(p).into_iter().flatten().flatten() {
                if e.file_type().is_ok_and(|t| t.is_dir()) {
                    find(root, &e.path(), depth + 1, out);
                }
            }
        }
    }
    let mut repos = vec![];
    find(root, root, 0, &mut repos);
    repos.sort();
    (repos, size(root))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes() {
        let root = Path::new("/r");
        let h = "a".repeat(64);
        assert!(matches!(route(root, "/config", false), Some(Target::Config(p)) if p == root));
        assert!(matches!(route(root, "/laptop/config", false), Some(Target::Config(p)) if p == root.join("laptop")));
        assert!(matches!(route(root, "/laptop/keys/", false), Some(Target::List(_, "keys"))));
        assert!(matches!(route(root, &format!("/a/b/data/{h}"), false), Some(Target::Object(p, "data", n)) if p == root.join("a").join("b") && n == h));
        assert!(matches!(route(root, "/laptop/", true), Some(Target::Repo(p)) if p == root.join("laptop")));
        assert!(route(root, "/../etc/config", false).is_none());
        assert!(route(root, "/.hidden/config", false).is_none());
        // upper case is not a restic name: it is a repository path, and the
        // object type alone is not a valid object
        assert!(matches!(route(root, &format!("/data/{}", "A".repeat(64)), false), Some(Target::Repo(_))));
    }

    #[test]
    fn redacts() {
        assert_eq!(crate::repo::redact("rest:https://u:secret@h:8000/repo"), "rest:https://u@h:8000/repo");
        assert_eq!(crate::repo::redact("s3:https://h/b/p"), "s3:https://h/b/p");
    }
}
