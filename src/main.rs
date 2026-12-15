//! HomewrightHQ custom integration `restic`, with two kinds of entries:
//!
//! - a Restic repository (REST server, S3-compatible storage or a folder)
//!   as a backup location, listed on HomewrightHQ's backup page next to the
//!   local folder and Google Drive (see `repo.rs`)
//! - a Restic REST server on the HomewrightHQ machine that other computers
//!   back up to (see `server.rs`)
//!
//! It speaks the plugin protocol (JSON-RPC 2.0, one object per line on
//! stdin and stdout) described in HomewrightHQ's `docs/custom-integrations.md`,
//! including the backup location methods (`backup/register_agent`,
//! `backup/list`, `backup/upload`, `backup/download`, `backup/delete`).

mod repo;
mod server;

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use crate::repo::{Fail, Target};

const DOMAIN: &str = "restic";
const DEFAULT_PORT: u64 = 8000;
/// How often the server's sensors are worked out (walking the folders).
const USAGE_EVERY: Duration = Duration::from_secs(300);

type Waiting = Arc<Mutex<HashMap<u64, mpsc::Sender<Value>>>>;

struct Init {
    data_dir: PathBuf,
    language: String,
}

static INIT: OnceLock<Init> = OnceLock::new();

fn danish() -> bool {
    INIT.get().is_none_or(|i| i.language.starts_with("da"))
}

pub fn data_dir() -> PathBuf {
    INIT.get()
        .map(|i| i.data_dir.clone())
        .or_else(|| std::env::var_os("HOMEWRIGHT_DATA_DIR").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn log(level: &str, msg: &str) {
    eprintln!("{level} {msg}");
}

/// Rustic's own log lines, warnings and worse, into the integration's log.
struct Logger;

impl log::Log for Logger {
    fn enabled(&self, m: &log::Metadata) -> bool {
        m.level() <= log::Level::Warn
    }
    fn log(&self, r: &log::Record) {
        if self.enabled(r.metadata()) {
            log(if r.level() == log::Level::Error { "ERROR" } else { "WARN" }, &r.args().to_string());
        }
    }
    fn flush(&self) {}
}

/// The writing half of the connection, and the calls waiting for a reply.
struct Out {
    waiting: Waiting,
    next: AtomicU64,
}

impl Out {
    fn send(&self, v: Value) {
        let mut o = std::io::stdout().lock();
        let _ = writeln!(o, "{v}");
        let _ = o.flush();
    }

    fn notify(&self, method: &str, params: Value) {
        self.send(json!({ "jsonrpc": "2.0", "method": method, "params": params }));
    }

    /// Call HomewrightHQ and wait for the result.
    fn call(&self, method: &str, params: Value) -> Result<Value, Value> {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, rx) = mpsc::channel();
        self.waiting.lock().unwrap().insert(id, tx);
        self.send(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }));
        let reply = rx.recv_timeout(Duration::from_secs(60)).map_err(|_| {
            self.waiting.lock().unwrap().remove(&id);
            json!({ "message": format!("{method}: no answer") })
        })?;
        match reply.get("error") {
            Some(e) => Err(e.clone()),
            None => Ok(reply["result"].clone()),
        }
    }
}

fn err(kind: &str, msg: impl Into<String>) -> Value {
    json!({ "code": -32000, "message": msg.into(), "data": { "kind": kind } })
}

fn fail_to_rpc(f: Fail) -> Value {
    match f {
        Fail::Password => err("auth_failed", f.to_string()),
        Fail::NotFound => err("not_found", f.to_string()),
        Fail::Unsupported(_) => err("invalid_argument", f.to_string()),
        Fail::NotInitialized | Fail::Other(_) => err("failed", f.to_string()),
    }
}

// ---------------------------------------------------------------------------
// entries

enum Entry {
    /// A repository as a backup location. One operation at a time.
    Repo { target: Target, lock: Arc<Mutex<()>> },
    /// The server runs until the entry is unloaded (dropping it stops it).
    Server { _server: server::Server, stop: mpsc::Sender<()> },
}

static ENTRIES: Mutex<Option<HashMap<String, Entry>>> = Mutex::new(None);

fn with_entries<T>(f: impl FnOnce(&mut HashMap<String, Entry>) -> T) -> T {
    f(ENTRIES.lock().unwrap().get_or_insert_with(HashMap::new))
}

/// An entry's setting: options over data.
fn setting<'a>(entry: &'a Value, key: &str) -> Option<&'a Value> {
    entry["options"].get(key).filter(|v| !v.is_null()).or_else(|| entry["data"].get(key))
}

fn s(entry: &Value, key: &str) -> String {
    setting(entry, key).and_then(Value::as_str).unwrap_or_default().to_string()
}

fn target_of(entry: &Value) -> Target {
    Target {
        repository: s(entry, "repository"),
        password: s(entry, "password"),
        access_key_id: s(entry, "access_key_id"),
        secret_access_key: s(entry, "secret_access_key"),
        region: s(entry, "region"),
    }
}

fn server_config(entry: &Value) -> server::Config {
    server::Config {
        port: setting(entry, "port").and_then(Value::as_u64).unwrap_or(DEFAULT_PORT) as u16,
        username: s(entry, "username"),
        password: s(entry, "password"),
        append_only: setting(entry, "append_only").and_then(Value::as_bool).unwrap_or(false),
        root: data_dir().join("no_backup").join("rest"),
    }
}

fn setup_entry(out: &Arc<Out>, p: &Value) -> Result<Value, Value> {
    let entry = &p["entry"];
    let entry_id = entry["entry_id"].as_str().ok_or_else(|| err("invalid_argument", "no entry_id"))?.to_string();
    match entry["data"]["kind"].as_str() {
        Some("server") => setup_server(out, entry, entry_id),
        _ => {
            let target = target_of(entry);
            // reachable, and the password opens it
            repo::open(&target, false, None).map_err(|f| match f {
                Fail::Password => err("auth_failed", f.to_string()),
                f => err("not_ready", f.to_string()),
            })?;
            with_entries(|m| m.insert(entry_id.clone(), Entry::Repo { target, lock: Arc::default() }));
            out.call("backup/register_agent", json!({ "entry_id": entry_id, "name": entry["title"] })).map_err(|e| {
                with_entries(|m| m.remove(&entry_id));
                if e["code"] == -32601 {
                    // no use retrying: an older HomewrightHQ has no backup locations from plugins
                    err("failed", t("Denne HomewrightHQ er for gammel: backupsteder fra plugins kræver 0.7.12 eller nyere",
                                    "This HomewrightHQ is too old: backup locations from plugins need 0.7.12 or newer"))
                } else {
                    err("not_ready", format!("backup/register_agent: {e}"))
                }
            })?;
            log("INFO", &format!("{entry_id}: backup location {}", repo::redact(&s(entry, "repository"))));
            Ok(Value::Null)
        }
    }
}

fn setup_server(out: &Arc<Out>, entry: &Value, entry_id: String) -> Result<Value, Value> {
    let cfg = server_config(entry);
    let (port, root, append_only) = (cfg.port, cfg.root.clone(), cfg.append_only);
    let srv = server::Server::start(cfg).map_err(|e| err("not_ready", e))?;
    log("INFO", &format!("{entry_id}: REST server on port {port}{}", if append_only { ", append-only" } else { "" }));
    let device = out
        .call(
            "device/register",
            json!({ "entry_id": entry_id, "device": {
                "identifiers": [[DOMAIN, entry_id]],
                "name": entry["title"],
                "manufacturer": "Restic",
                "model": "REST server",
                "sw_version": env!("CARGO_PKG_VERSION"),
                "entry_type": "service",
            } }),
        )
        .map_err(|e| err("failed", format!("device/register: {e}")))?;
    let da = danish();
    let add = |key: &str, name: &str, extra: Value| -> Option<String> {
        let mut spec = json!({ "domain": "sensor", "unique_id": format!("{entry_id}-{key}"), "name": name, "device_id": device["id"],
                               "suggested_object_id": format!("restic_server_{key}") });
        spec.as_object_mut()?.extend(extra.as_object().cloned().unwrap_or_default());
        out.call("entity/add", json!({ "entry_id": entry_id, "entity": spec, "handler": false })).ok()?["entity_id"].as_str().map(String::from)
    };
    let size = add("size", if da { "Lagret" } else { "Stored" }, json!({ "device_class": "data_size", "unit_of_measurement": "MB", "state_class": "measurement", "icon": "mdi:database" }));
    let repos = add("repositories", "Repositories", json!({ "icon": "mdi:archive", "state_class": "measurement" }));
    let last = add("last_snapshot", if da { "Seneste snapshot" } else { "Last snapshot" }, json!({ "device_class": "timestamp", "icon": "mdi:backup-restore" }));

    let activity = srv.activity.clone();
    let (stop, stopped) = mpsc::channel::<()>();
    let poll_out = out.clone();
    std::thread::spawn(move || {
        let mut next_usage = Instant::now();
        let mut shown_last = None;
        loop {
            if Instant::now() >= next_usage {
                next_usage = Instant::now() + USAGE_EVERY;
                let (names, bytes) = server::usage(&root);
                if let Some(id) = &size {
                    let _ = poll_out.call("state/set", json!({ "entity_id": id, "state": format!("{:.1}", bytes as f64 / 1e6) }));
                }
                if let Some(id) = &repos {
                    let _ = poll_out.call("state/set", json!({ "entity_id": id, "state": names.len().to_string(), "attributes": { "repositories": names } }));
                }
            }
            let now_last = activity.last_snapshot.lock().unwrap().clone();
            if now_last != shown_last {
                if let (Some(id), Some((secs, repo))) = (&last, &now_last) {
                    let at = rustic_core::jiff::Timestamp::from_second(*secs as i64).map(|t| t.to_string()).unwrap_or_default();
                    let _ = poll_out.call("state/set", json!({ "entity_id": id, "state": at, "attributes": { "repository": repo } }));
                }
                shown_last = now_last;
            }
            if !matches!(stopped.recv_timeout(Duration::from_secs(15)), Err(mpsc::RecvTimeoutError::Timeout)) {
                return;
            }
        }
    });
    with_entries(|m| m.insert(entry_id, Entry::Server { _server: srv, stop }));
    Ok(Value::Null)
}

fn unload_entry(p: &Value) -> Value {
    if let Some(id) = p["entry_id"].as_str() {
        if let Some(Entry::Server { stop, .. }) = with_entries(|m| m.remove(id)) {
            let _ = stop.send(());
        }
    }
    Value::Null
}

// ---------------------------------------------------------------------------
// backup location

fn repo_of(p: &Value) -> Result<(Target, Arc<Mutex<()>>), Value> {
    let id = p["entry_id"].as_str().unwrap_or_default();
    with_entries(|m| match m.get(id) {
        Some(Entry::Repo { target, lock }) => Ok((target.clone(), lock.clone())),
        _ => Err(err("not_found", format!("entry {id} is not a loaded repository"))),
    })
}

/// `backup/progress` for a transfer, at most once a second.
fn reporter(out: &Arc<Out>, transfer_id: &Value) -> repo::Report {
    let (out, tid) = (out.clone(), transfer_id.clone());
    let last = Mutex::new(None::<Instant>);
    Arc::new(move |done, total| {
        let mut l = last.lock().unwrap();
        let end = total > 0 && done >= total;
        if end || l.is_none_or(|t| t.elapsed() >= Duration::from_secs(1)) {
            *l = Some(Instant::now());
            out.notify("backup/progress", json!({ "transfer_id": tid, "done": done, "total": total }));
        }
    })
}

fn backup_call(out: &Arc<Out>, method: &str, p: &Value) -> Result<Value, Value> {
    let (target, lock) = repo_of(p)?;
    let path = || p["path"].as_str().map(PathBuf::from).ok_or_else(|| err("invalid_argument", "path is missing"));
    let backup_id = || p["backup_id"].as_str().ok_or_else(|| err("invalid_argument", "backup_id is missing"));
    let _held = lock.lock().unwrap();
    match method {
        "backup/list" => repo::list(&target).map(Value::Array).map_err(fail_to_rpc),
        "backup/upload" => repo::upload(&target, &path()?, &p["manifest"], reporter(out, &p["transfer_id"])).map(|_| Value::Null).map_err(fail_to_rpc),
        "backup/download" => repo::download(&target, backup_id()?, &path()?, reporter(out, &p["transfer_id"])).map(|_| Value::Null).map_err(fail_to_rpc),
        "backup/delete" => {
            repo::delete(&target, backup_id()?).map_err(fail_to_rpc)?;
            // freeing the space can take a while: after the answer, still one operation at a time
            let lock = lock.clone();
            std::thread::spawn(move || {
                let _held = lock.lock().unwrap();
                if let Err(e) = repo::prune(&target) {
                    log("WARN", &format!("prune: {e}"));
                }
            });
            Ok(Value::Null)
        }
        _ => Err(err("not_supported", method)),
    }
}

// ---------------------------------------------------------------------------
// flows

fn t<'a>(da: &'a str, en: &'a str) -> &'a str {
    if danish() {
        da
    } else {
        en
    }
}

fn form(step_id: &str, schema: Value, errors: Map<String, Value>, placeholders: Value) -> Value {
    json!({ "result": { "type": "form", "step_id": step_id, "schema": schema, "errors": errors, "description_placeholders": placeholders } })
}

fn kind_form() -> Value {
    let schema = json!({
        "type": "object",
        "required": ["kind"],
        "properties": {
            "kind": { "type": "string", "title": t("Hvad skal sættes op?", "What do you want to set up?"), "enum": ["repository", "server"], "default": "repository" },
        },
    });
    form("user", schema, Map::new(), json!({}))
}

fn repo_schema(d: &Value, with_repository: bool) -> Value {
    let get = |k: &str| d.get(k).and_then(Value::as_str).unwrap_or_default();
    let mut props = json!({
        "password": { "type": "string", "title": t("Repository-adgangskode", "Repository password"), "format": "password" },
        "access_key_id": { "type": "string", "title": "Access key ID (s3:)", "default": get("access_key_id") },
        "secret_access_key": { "type": "string", "title": "Secret access key (s3:)", "format": "password" },
        "region": { "type": "string", "title": "Region (s3:)", "default": get("region"), "x-advanced": true },
    });
    let mut required = vec!["password"];
    if with_repository {
        props["repository"] = json!({ "type": "string", "title": "Repository", "default": get("repository"),
            "description": "rest:https://user:password@host:8000/name, s3:https://s3.eu-central-003.backblazeb2.com/bucket/path" });
        props["create"] = json!({ "type": "boolean", "title": t("Opret repository, hvis det ikke findes", "Create the repository if there is none"), "default": true });
        required.insert(0, "repository");
    }
    json!({ "type": "object", "required": required, "properties": props })
}

fn server_schema(d: &Value, with_port: bool) -> Value {
    let mut props = json!({
        "username": { "type": "string", "title": t("Brugernavn", "User name"), "default": d.get("username").and_then(Value::as_str).unwrap_or("restic") },
        "password": { "type": "string", "title": t("Adgangskode", "Password"), "format": "password" },
        "append_only": { "type": "boolean", "title": t("Kun tilføjelser (append-only)", "Append-only"),
            "default": d.get("append_only").and_then(Value::as_bool).unwrap_or(false),
            "description": t("Klienter kan ikke slette snapshots. Det beskytter mod ransomware, men så kan forget og prune ikke køres fra dem.",
                             "Clients cannot delete snapshots. This protects against ransomware, but forget and prune can then not be run from them.") },
    });
    let mut required = vec!["username", "password"];
    if with_port {
        props["port"] = json!({ "type": "integer", "title": "Port", "minimum": 1024, "maximum": 65535, "default": d.get("port").and_then(Value::as_u64).unwrap_or(DEFAULT_PORT) });
        required.insert(0, "port");
    }
    json!({ "type": "object", "required": required, "properties": props })
}

fn one_error(field: &str, code: &str) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert(field.into(), json!(code));
    m
}

/// Try the repository; `Err` is the form's errors and placeholders.
fn check_repo(target: &Target, create: bool) -> Result<(), (Map<String, Value>, Value)> {
    match repo::open(target, create, None) {
        Ok(_) => Ok(()),
        Err(Fail::Password) => Err((one_error("password", "wrong_password"), json!({}))),
        Err(Fail::NotInitialized) => Err((one_error("base", "not_initialized"), json!({}))),
        Err(Fail::Unsupported(m)) => Err((one_error("repository", "unsupported"), json!({ "error": m }))),
        Err(f) => Err((one_error("base", "cannot_connect"), json!({ "error": f.to_string() }))),
    }
}

fn target_from_input(i: &Value, repository: Option<String>) -> Target {
    let g = |k: &str| i.get(k).and_then(Value::as_str).unwrap_or_default().trim().to_string();
    Target {
        repository: repository.unwrap_or_else(|| g("repository")),
        password: i.get("password").and_then(Value::as_str).unwrap_or_default().to_string(),
        access_key_id: g("access_key_id"),
        secret_access_key: g("secret_access_key"),
        region: g("region"),
    }
}

fn repo_data(t: &Target) -> Value {
    json!({ "password": t.password, "access_key_id": t.access_key_id, "secret_access_key": t.secret_access_key, "region": t.region })
}

/// The server's input, or the form again.
fn read_server(step: &str, i: &Value, with_port: bool) -> Result<Value, Value> {
    let username = i["username"].as_str().unwrap_or_default().trim().to_string();
    let password = i["password"].as_str().unwrap_or_default().to_string();
    let port = i["port"].as_u64().or_else(|| i["port"].as_f64().map(|f| f as u64)).unwrap_or(DEFAULT_PORT);
    let bad = |field: &str, code: &str| Err(form(step, server_schema(i, with_port), one_error(field, code), json!({})));
    if with_port && !(1024..=65535).contains(&port) {
        return bad("port", "port_range");
    }
    if username.is_empty() || username.contains(':') {
        return bad("username", "username");
    }
    if password.len() < 8 {
        return bad("password", "password_short");
    }
    if with_port && std::net::TcpListener::bind(("0.0.0.0", port as u16)).is_err() {
        return bad("port", "port_in_use");
    }
    let mut v = json!({ "username": username, "password": password, "append_only": i["append_only"].as_bool().unwrap_or(false) });
    if with_port {
        v["port"] = json!(port);
    }
    Ok(v)
}

fn config_flow(p: &Value) -> Result<Value, Value> {
    let input = &p["input"];
    let step = p["step"].as_str().unwrap_or("user");
    if input.is_null() {
        return Ok(kind_form());
    }
    match step {
        "user" => match input["kind"].as_str() {
            Some("server") => Ok(form("server", server_schema(&json!({}), true), Map::new(), json!({}))),
            _ => Ok(form("repository", repo_schema(&json!({}), true), Map::new(), json!({}))),
        },
        "repository" => {
            let target = target_from_input(input, None);
            if let Err((errors, ph)) = check_repo(&target, input["create"].as_bool().unwrap_or(true)) {
                return Ok(form("repository", repo_schema(input, true), errors, ph));
            }
            let shown = repo::redact(&target.repository);
            let mut data = repo_data(&target);
            data["kind"] = json!("repository");
            data["repository"] = json!(target.repository);
            Ok(json!({ "result": { "type": "create_entry", "title": format!("Restic: {shown}"), "data": data }, "unique_id": format!("repository:{shown}") }))
        }
        "server" => match read_server("server", input, true) {
            Ok(mut data) => {
                let port = data["port"].clone();
                data["kind"] = json!("server");
                Ok(json!({ "result": { "type": "create_entry", "title": format!("{} {port}", t("Restic-server på port", "Restic server on port")), "data": data },
                           "unique_id": format!("server:{port}") }))
            }
            Err(form) => Ok(form),
        },
        s => Err(err("invalid_argument", format!("unknown step {s}"))),
    }
}

fn options_flow(p: &Value) -> Result<Value, Value> {
    let entry = &p["flow"]["entry"];
    let input = &p["input"];
    let server = entry["data"]["kind"] == "server";
    // what is set now, without the secrets
    let current = |keys: &[&str]| -> Value { keys.iter().map(|k| (k.to_string(), setting(entry, k).cloned().unwrap_or(Value::Null))).collect::<Map<_, _>>().into() };
    if input.is_null() {
        return Ok(if server {
            form("options", server_schema(&current(&["username", "append_only"]), false), Map::new(), json!({}))
        } else {
            form("options", repo_schema(&current(&["access_key_id", "region"]), false), Map::new(), json!({}))
        });
    }
    if server {
        return match read_server("options", input, false) {
            Ok(data) => Ok(json!({ "result": { "type": "create_entry", "title": "", "data": data } })),
            Err(form) => Ok(form),
        };
    }
    let target = target_from_input(input, Some(s(entry, "repository")));
    if let Err((errors, ph)) = check_repo(&target, false) {
        return Ok(form("options", repo_schema(input, false), errors, ph));
    }
    Ok(json!({ "result": { "type": "create_entry", "title": "", "data": repo_data(&target) } }))
}

fn diagnostics(p: &Value) -> Value {
    let entry = &p["entry"];
    let mut d = entry["data"].clone();
    let mut o = entry["options"].clone();
    for v in [&mut d, &mut o] {
        if let Some(m) = v.as_object_mut() {
            for k in ["password", "secret_access_key"] {
                if m.contains_key(k) {
                    m.insert(k.into(), json!("**REDACTED**"));
                }
            }
            if let Some(r) = m.get("repository").and_then(Value::as_str).map(repo::redact) {
                m.insert("repository".into(), json!(r));
            }
        }
    }
    let usage = (d["kind"] == "server").then(|| {
        let (repos, bytes) = server::usage(&data_dir().join("no_backup").join("rest"));
        json!({ "repositories": repos, "bytes": bytes })
    });
    json!({ "version": env!("CARGO_PKG_VERSION"), "data": d, "options": o, "server": usage })
}

fn handle(out: &Arc<Out>, method: &str, p: &Value) -> Result<Value, Value> {
    match method {
        "initialize" => {
            let _ = INIT.set(Init {
                data_dir: p["data_dir"].as_str().map(PathBuf::from).unwrap_or_else(data_dir),
                language: p["language"].as_str().unwrap_or("en").to_string(),
            });
            log("INFO", &format!("{DOMAIN} {}", env!("CARGO_PKG_VERSION")));
            Ok(json!({ "api_version": 1, "options_flow": true }))
        }
        "config_flow" => config_flow(p),
        "options_flow" => options_flow(p),
        "setup_entry" => setup_entry(out, p),
        "unload_entry" => Ok(unload_entry(p)),
        "backup/list" | "backup/upload" | "backup/download" | "backup/delete" => backup_call(out, method, p),
        "diagnostics" => Ok(diagnostics(p)),
        "remove_device" => Ok(Value::Null),
        "state/changed" => Ok(Value::Null),
        "service/call" | "entity/call_service" => Err(err("not_supported", "restic has no services")),
        _ => Err(json!({ "code": -32601, "message": format!("unknown method {method}") })),
    }
}

fn main() {
    let _ = log::set_logger(&Logger).map(|()| log::set_max_level(log::LevelFilter::Warn));
    let out = Arc::new(Out { waiting: Arc::default(), next: AtomicU64::new(0) });
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                log("WARN", &format!("bad line: {e}"));
                continue;
            }
        };
        let Some(method) = msg.get("method").and_then(Value::as_str).map(String::from) else {
            // a reply to one of our calls
            if let Some(tx) = msg["id"].as_u64().and_then(|id| out.waiting.lock().unwrap().remove(&id)) {
                let _ = tx.send(msg);
            }
            continue;
        };
        if method == "shutdown" {
            break;
        }
        // answered on a thread, so calls back to HomewrightHQ get their replies meanwhile
        let out = out.clone();
        std::thread::spawn(move || {
            let res = handle(&out, &method, &msg["params"]);
            if let Some(id) = msg.get("id").filter(|v| !v.is_null()) {
                out.send(match res {
                    Ok(r) => json!({ "jsonrpc": "2.0", "id": id, "result": r }),
                    Err(e) => json!({ "jsonrpc": "2.0", "id": id, "error": e }),
                });
            }
        });
    }
}
