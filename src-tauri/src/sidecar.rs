use fs2::FileExt;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tauri::AppHandle;
use tauri_plugin_shell::process::CommandChild;
use tauri_plugin_shell::ShellExt;

const RUNTIME_HEALTH_TIMEOUT: Duration = Duration::from_millis(500);
const RUNTIME_BOOT_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const RUNTIME_BOOT_WAIT_INTERVAL: Duration = Duration::from_millis(200);
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_secs(1);
// A signed PyInstaller one-file build can spend tens of seconds unpacking
// native dependencies before Python starts, then still have legitimate
// one-time startup migrations to finish. Keep this comfortably above the
// observed cold-start cost while retaining a finite failure boundary.
const SIDECAR_HEALTH_TIMEOUT: Duration = Duration::from_secs(90);
// Allow another backend the same startup budget as our own child.
// If it still owns the lock afterwards, leave it running and offer a retry.
const RUNTIME_LOCK_WAIT_TIMEOUT: Duration = SIDECAR_HEALTH_TIMEOUT;

/// Startup failures with distinct recovery guidance.
#[derive(Debug, Clone)]
pub enum SidecarStartError {
    /// The sidecar exited with a structured `incompatible_database` signal
    /// on stderr. The launcher surfaces `db_path` so the user knows which
    /// file to back up. `newer` means the database was migrated by a newer
    /// Vireo than this build — the remedy is updating the app, NOT moving
    /// the file aside.
    IncompatibleDatabase {
        db_path: String,
        reason: String,
        newer: bool,
    },
    /// Another server owns the catalog but we could not attach to it.
    BackendBusy,
    /// A live peer must stay in control of its catalog and any running jobs.
    IncompatibleServer {
        port: u16,
        version: String,
        build: String,
    },
    /// Any other failure (spawn error, generic early exit, health timeout).
    Generic(String),
}

impl std::fmt::Display for SidecarStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IncompatibleDatabase {
                db_path, reason, ..
            } => {
                write!(f, "Incompatible database at {}: {}", db_path, reason)
            }
            Self::BackendBusy => f.write_str("Another Vireo server holds the startup lock."),
            Self::IncompatibleServer { port, version, build } => write!(
                f,
                "This app is Vireo {} (build {}). The server on port {port} reports version {version} (build {build}).",
                env!("CARGO_PKG_VERSION"),
                env!("VIREO_BUILD_COMMIT").get(..12).unwrap_or("unknown"),
            ),
            Self::Generic(msg) => f.write_str(msg),
        }
    }
}

/// Structured error payload the Python sidecar writes to stderr when it
/// can't start. See `vireo/app.py`'s `IncompatibleDatabaseError` handler.
#[derive(serde::Deserialize)]
struct SidecarErrorPayload {
    error: String,
    db_path: Option<String>,
    reason: Option<String>,
    newer: Option<bool>,
}

/// Recognize startup failures on stderr, ignoring ordinary log lines.
fn parse_structured_error(line: &str) -> Option<SidecarStartError> {
    let trimmed = line.trim();
    if !trimmed.starts_with('{') {
        return None;
    }
    let payload: SidecarErrorPayload = serde_json::from_str(trimmed).ok()?;
    match payload.error.as_str() {
        "incompatible_database" => Some(SidecarStartError::IncompatibleDatabase {
            db_path: payload.db_path.unwrap_or_default(),
            reason: payload.reason.unwrap_or_else(|| "no details".into()),
            newer: payload.newer.unwrap_or(false),
        }),
        // A peer may have taken the lock between discovery and spawn.
        "already_running" => Some(SidecarStartError::BackendBusy),
        "startup_failed" => {
            let reason = payload
                .reason
                .unwrap_or_else(|| "The Vireo backend could not start.".into());
            Some(SidecarStartError::Generic(reason))
        }
        _ => None,
    }
}

/// Holds the sidecar child process so we can shut it down on exit.
pub struct SidecarState {
    pub child: Mutex<Option<CommandChild>>,
    pub port: u16,
    pub token: Option<String>,
    shutdown_on_exit: bool,
    client_marker: Option<std::path::PathBuf>,
}

impl SidecarState {
    pub fn unmanaged(port: u16) -> Self {
        Self {
            child: Mutex::new(None),
            port,
            token: None,
            shutdown_on_exit: false,
            client_marker: None,
        }
    }

    /// Whether quitting this window stops the backend, when no other window
    /// uses it. A headless or manually started backend keeps running.
    pub fn stops_on_exit(&self) -> bool {
        self.shutdown_on_exit
    }

    fn owned(child: CommandChild, port: u16, token: String) -> Self {
        Self {
            child: Mutex::new(Some(child)),
            port,
            token: Some(token),
            shutdown_on_exit: true,
            client_marker: register_gui_client(),
        }
    }

    fn attached(runtime: RuntimeInfo) -> Option<Self> {
        let shutdown_on_exit = runtime.mode.as_deref() == Some("gui");
        if shutdown_on_exit {
            return with_gui_clients_lock(|| {
                let client_marker = register_gui_client_unlocked();
                if !runtime_health_is_vireo(runtime.port, &runtime.token, RUNTIME_HEALTH_TIMEOUT) {
                    remove_gui_client(&client_marker);
                    return None;
                }
                Some(Self {
                    child: Mutex::new(None),
                    port: runtime.port,
                    token: Some(runtime.token),
                    shutdown_on_exit,
                    client_marker,
                })
            });
        }
        if !runtime_health_is_vireo(runtime.port, &runtime.token, RUNTIME_HEALTH_TIMEOUT) {
            return None;
        }
        Some(Self {
            child: Mutex::new(None),
            port: runtime.port,
            token: Some(runtime.token),
            shutdown_on_exit,
            client_marker: None,
        })
    }
}

#[derive(serde::Deserialize)]
struct RuntimeInfo {
    port: u16,
    token: String,
    mode: Option<String>,
    // An old or malformed build stamp must not hide a live server from
    // discovery. Check it only after the server authenticates the token.
    #[serde(default)]
    version: serde_json::Value,
    #[serde(default)]
    build_commit: serde_json::Value,
}

impl RuntimeInfo {
    fn check_build(&self) -> Result<(), SidecarStartError> {
        let version = self.version.as_str().unwrap_or_default();
        let commit = self.build_commit.as_str().unwrap_or_default();
        // Two checkouts can have the same release number. Use the full
        // startup stamp tied to this token, even if the files changed since.
        let valid_commit = crate::build_commit::is_valid(commit, true);
        if version == env!("CARGO_PKG_VERSION")
            && valid_commit
            && commit == env!("VIREO_BUILD_COMMIT")
        {
            return Ok(());
        }
        // Only display bounded, single-line build identifiers. Never format
        // the runtime record itself: it also holds the API token.
        let version = if (1..=64).contains(&version.len())
            && version
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".+-".contains(&b))
        {
            version
        } else {
            "unknown"
        };
        let build = if valid_commit {
            &commit[..12]
        } else {
            "unknown"
        };
        Err(SidecarStartError::IncompatibleServer {
            port: self.port,
            version: version.into(),
            build: build.into(),
        })
    }
}

#[derive(serde::Deserialize)]
struct HealthResponse {
    service: Option<String>,
}

/// Find a free TCP port.
/// NOTE: There is an inherent TOCTOU race between releasing this port and the
/// sidecar binding to it. If another process grabs it first, the sidecar will
/// fail to start and the health-check will surface the error.
fn find_free_port() -> std::io::Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

// A backend that just quit can hold its port for a moment after it releases
// the runtime lock, so a busy saved port gets a short grace period.
const SAVED_PORT_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

fn desktop_port_path() -> Option<std::path::PathBuf> {
    crate::app_paths::default_path("desktop_port")
}

fn read_saved_port(path: &std::path::Path) -> Option<u16> {
    let text = std::fs::read_to_string(path).ok()?;
    text.trim().parse::<u16>().ok().filter(|port| *port != 0)
}

fn port_is_free(port: u16) -> bool {
    std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
}

/// Choose the backend port, preferring the one the last launch used.
///
/// The webview keeps localStorage per origin, and the origin includes the
/// port. Reusing the port keeps every page's saved state (the iNaturalist
/// username, remembered tabs, filters) across restarts.
fn choose_port(saved: Option<u16>, wait: Duration) -> std::io::Result<u16> {
    if let Some(port) = saved {
        let start = std::time::Instant::now();
        loop {
            if port_is_free(port) {
                return Ok(port);
            }
            if start.elapsed() >= wait {
                log::warn!(
                    "Saved backend port {port} is in use; using another port for this launch, so pages start without their saved browser state"
                );
                break;
            }
            std::thread::sleep(RUNTIME_BOOT_WAIT_INTERVAL);
        }
    }
    find_free_port()
}

/// The port to write after a launch: only a first choice, never a fallback
/// taken while the saved port was busy.
fn port_to_remember(saved: Option<u16>, port: u16) -> Option<u16> {
    saved.is_none().then_some(port)
}

fn save_port(path: &std::path::Path, port: u16) {
    if let Err(error) = std::fs::write(path, port.to_string()) {
        log::warn!("Could not save backend port to {}: {error}", path.display());
    }
}

/// Wait for the sidecar to respond to /api/health, racing against an
/// early exit signaled through `early_exit`. The supervisor task fills
/// this `Mutex` when it sees the structured `incompatible_database`
/// stderr line or a `Terminated` event, so we fail fast instead of
/// blocking the full `timeout` on a sidecar that already gave up.
fn wait_for_health(
    port: u16,
    timeout: Duration,
    early_exit: Arc<Mutex<Option<SidecarStartError>>>,
) -> Result<(), SidecarStartError> {
    let start = std::time::Instant::now();
    let url = format!("http://127.0.0.1:{}/api/health", port);
    loop {
        if let Some(err) = early_exit.lock().unwrap_or_else(|e| e.into_inner()).clone() {
            return Err(err);
        }
        let elapsed = start.elapsed();
        if elapsed >= timeout {
            return Err(SidecarStartError::Generic(format!(
                "Sidecar did not become healthy within {}s",
                timeout.as_secs()
            )));
        }
        // Bound every synchronous probe by both the short per-request cap
        // and the remaining overall startup budget. Without this, a process
        // that accepts TCP but never responds can block this loop forever
        // and prevent the timeout path from killing the child.
        let probe_timeout = std::cmp::min(HEALTH_PROBE_TIMEOUT, timeout - elapsed);
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_connect(Some(probe_timeout))
            .timeout_global(Some(probe_timeout))
            .build()
            .into();
        match agent.get(&url).call() {
            Ok(resp) if resp.status() == 200 => return Ok(()),
            _ => {
                let remaining = timeout.saturating_sub(start.elapsed());
                if !remaining.is_zero() {
                    std::thread::sleep(std::cmp::min(RUNTIME_BOOT_WAIT_INTERVAL, remaining));
                }
            }
        }
    }
}

fn runtime_json_path() -> Option<std::path::PathBuf> {
    crate::app_paths::default_path("runtime")
}

fn runtime_lock_path() -> Option<std::path::PathBuf> {
    crate::app_paths::default_path("runtime_lock")
}

fn read_runtime_json(path: &std::path::Path) -> Option<RuntimeInfo> {
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice::<RuntimeInfo>(&bytes).ok()
}

fn runtime_health_is_vireo(port: u16, token: &str, timeout: Duration) -> bool {
    let url = format!("http://127.0.0.1:{}/api/v1/health", port);
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_connect(Some(timeout))
        .timeout_recv_response(Some(timeout))
        .build()
        .into();
    let Ok(mut resp) = agent.get(&url).header("X-Vireo-Token", token).call() else {
        return false;
    };
    if resp.status() != 200 {
        return false;
    }
    let Ok(body) = resp.body_mut().read_to_string() else {
        return false;
    };
    let Ok(health) = serde_json::from_str::<HealthResponse>(&body) else {
        return false;
    };
    health.service.as_deref() == Some("vireo")
}

// The backend holds an exclusive OS lock for its lifetime. Only a successful
// probe confirms release. A missing or inaccessible file is inconclusive.
fn runtime_lock_is_held(path: &std::path::Path) -> std::io::Result<bool> {
    let file = std::fs::File::open(path)?;
    match FileExt::try_lock_shared(&file) {
        Ok(()) => Ok(false),
        Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

pub fn backend_has_stopped(token: &str) -> bool {
    // Another instance may have already taken the lock after this one died.
    if runtime_json_path()
        .and_then(|path| read_runtime_json(&path))
        .is_some_and(|runtime| runtime.token != token)
    {
        return true;
    }
    runtime_lock_path().is_some_and(|path| matches!(runtime_lock_is_held(&path), Ok(false)))
}

fn existing_runtime() -> Result<Option<RuntimeInfo>, SidecarStartError> {
    let (Some(path), Some(lock_path)) = (runtime_json_path(), runtime_lock_path()) else {
        return Ok(None);
    };
    wait_for_runtime(&path, &lock_path, RUNTIME_LOCK_WAIT_TIMEOUT)
}

fn wait_for_runtime(
    path: &std::path::Path,
    lock_path: &std::path::Path,
    lock_timeout: Duration,
) -> Result<Option<RuntimeInfo>, SidecarStartError> {
    let start = std::time::Instant::now();

    loop {
        if let Some(runtime) = read_runtime_json(path) {
            if runtime_health_is_vireo(runtime.port, &runtime.token, RUNTIME_HEALTH_TIMEOUT) {
                runtime.check_build()?;
                return Ok(Some(runtime));
            }
        }

        let lock_held = runtime_lock_is_held(lock_path).unwrap_or(false);
        if lock_held {
            if start.elapsed() >= lock_timeout {
                return Err(SidecarStartError::BackendBusy);
            }
        } else if !path.exists() || start.elapsed() >= RUNTIME_BOOT_WAIT_TIMEOUT {
            return Ok(None);
        }

        std::thread::sleep(RUNTIME_BOOT_WAIT_INTERVAL);
    }
}

fn gui_clients_dir() -> Option<std::path::PathBuf> {
    crate::app_paths::default_path("gui_clients")
}

fn gui_clients_lock_path() -> Option<std::path::PathBuf> {
    crate::app_paths::default_path("gui_clients_lock")
}

fn with_gui_clients_lock<T>(f: impl FnOnce() -> T) -> T {
    let Some(path) = gui_clients_lock_path() else {
        return f();
    };
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            log::warn!("Failed to create Vireo state directory: {}", e);
            return f();
        }
    }
    let Ok(file) = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
    else {
        return f();
    };
    if let Err(e) = file.lock_exclusive() {
        log::warn!("Failed to lock Vireo GUI client state: {}", e);
        return f();
    }
    let result = f();
    let _ = FileExt::unlock(&file);
    result
}

fn register_gui_client_unlocked() -> Option<std::path::PathBuf> {
    let dir = gui_clients_dir()?;
    if let Err(e) = std::fs::create_dir_all(&dir) {
        log::warn!("Failed to create Vireo GUI client directory: {}", e);
        return None;
    }
    let marker = dir.join(format!("{}.client", std::process::id()));
    if let Err(e) = std::fs::write(&marker, b"") {
        log::warn!("Failed to write Vireo GUI client marker: {}", e);
        return None;
    }
    Some(marker)
}

fn register_gui_client() -> Option<std::path::PathBuf> {
    with_gui_clients_lock(register_gui_client_unlocked)
}

fn remove_gui_client(marker: &Option<std::path::PathBuf>) {
    if let Some(marker) = marker {
        let _ = std::fs::remove_file(marker);
    }
}

/// The process ids of the GUI clients registered on the shared backend that
/// are still running. Markers of exited clients are removed on the way. A
/// missing registry means no clients; one that cannot be read is an error.
fn live_gui_client_pids() -> std::io::Result<Vec<u32>> {
    let Some(dir) = gui_clients_dir() else {
        return Ok(Vec::new());
    };
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };

    let mut pids = Vec::new();
    for entry in entries {
        // An entry that fails to read leaves the scan incomplete; report it
        // rather than count only the clients read before it.
        let path = entry?.path();
        let Some(pid) = path
            .file_stem()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if process_is_alive(pid) {
            pids.push(pid);
        } else {
            let _ = std::fs::remove_file(path);
        }
    }
    Ok(pids)
}

/// Whether a Vireo window in another process shares this backend. Installing
/// an update replaces the application files that window is running, so a
/// registry that cannot be read counts as shared: the update then waits for
/// an answer, or for the next launch, rather than assuming no one else.
pub fn other_gui_clients_attached() -> bool {
    let own = std::process::id();
    with_gui_clients_lock(|| match live_gui_client_pids() {
        Ok(pids) => pids.into_iter().any(|pid| pid != own),
        Err(error) => {
            log::warn!("Could not read the Vireo GUI client registry: {error}");
            true
        }
    })
}

#[cfg(unix)]
fn process_is_alive(pid: u32) -> bool {
    let pid_arg = pid.to_string();
    std::process::Command::new("kill")
        .args(["-0", &pid_arg])
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

#[cfg(windows)]
fn process_is_alive(pid: u32) -> bool {
    let filter = format!("PID eq {}", pid);
    let Ok(output) = std::process::Command::new("tasklist")
        .args(["/FI", &filter, "/FO", "CSV", "/NH"])
        .output()
    else {
        return false;
    };
    if !output.status.success() {
        return false;
    }

    let pid_arg = pid.to_string();
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout.lines().any(|line| {
        line.split(',')
            .nth(1)
            .map(|field| field.trim_matches('"') == pid_arg)
            .unwrap_or(false)
    })
}

#[cfg(not(any(unix, windows)))]
fn process_is_alive(_pid: u32) -> bool {
    false
}

/// Spawn the Python sidecar and wait for it to be ready.
pub fn start_sidecar(app: &AppHandle, defaults: bool) -> Result<SidecarState, SidecarStartError> {
    log::info!("Startup: checking for an existing backend");
    let attach_start = std::time::Instant::now();
    while let Some(runtime) = existing_runtime()? {
        if defaults {
            return Err(SidecarStartError::Generic(
                "Quit the other Vireo server before starting with temporary settings.".into(),
            ));
        }
        log::info!(
            "Using existing Vireo backend from runtime.json on port {}",
            runtime.port
        );
        if let Some(state) = SidecarState::attached(runtime) {
            return Ok(state);
        }

        if attach_start.elapsed() >= RUNTIME_LOCK_WAIT_TIMEOUT {
            return Err(SidecarStartError::BackendBusy);
        }
        log::info!("Existing Vireo backend stopped while attaching; retrying discovery");
        std::thread::sleep(RUNTIME_BOOT_WAIT_INTERVAL);
    }

    // Temporary settings must not leave anything behind, and they get their
    // own browser storage so the regular session's saved page state stays out.
    let port_path = desktop_port_path().filter(|_| !defaults);
    let saved_port = port_path.as_deref().and_then(read_saved_port);
    let port = choose_port(saved_port, SAVED_PORT_WAIT_TIMEOUT).map_err(|error| {
        SidecarStartError::Generic(format!("Could not reserve a local port: {error}"))
    })?;

    // macOS GUI apps get a minimal PATH that excludes Homebrew directories,
    // so tools like exiftool won't be found. Prepend common Homebrew paths.
    #[cfg(target_os = "macos")]
    let extended_path = {
        let path = std::env::var("PATH").unwrap_or_default();
        format!("/opt/homebrew/bin:/usr/local/bin:{}", path)
    };

    let mut cmd = app.shell().sidecar("vireo-server").map_err(|e| {
        SidecarStartError::Generic(format!("Failed to create sidecar command: {}", e))
    })?;

    #[cfg(target_os = "macos")]
    {
        cmd = cmd.env("PATH", &extended_path);
    }

    if defaults {
        // Never rotate backups or run background maintenance using temporary
        // preferences in place of the user's configured retention policy.
        cmd = cmd.env("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS", "1");
    }
    log::info!("Startup: launching bundled server on port {port}");
    let spawn_start = std::time::Instant::now();
    let (mut rx, child) = cmd
        .env("VIREO_LOG_BUNDLE_STARTUP", "1")
        .env("VIREO_TEMPORARY_SETTINGS", if defaults { "1" } else { "0" })
        .args([
            "--port",
            &port.to_string(),
            "--no-browser",
            "--db",
            &crate::app_paths::path_in(&dirs::home_dir().unwrap_or_default(), "database")
                .to_string_lossy(),
        ])
        .spawn()
        .map_err(|e| SidecarStartError::Generic(format!("Failed to spawn sidecar: {}", e)))?;

    log::info!("Startup: spawned bundled server (pid {})", child.pid());

    // Shared slot the supervisor task fills when the sidecar gives up
    // before /api/health responds. `wait_for_health` polls this in
    // parallel so a structured failure cuts the 30s timeout short and
    // carries the typed error back to the launcher.
    let early_exit: Arc<Mutex<Option<SidecarStartError>>> = Arc::new(Mutex::new(None));
    let early_exit_supervisor = Arc::clone(&early_exit);

    // Log sidecar stdout/stderr in a background task and watch stderr
    // for the structured error payload that signals a graceful refusal
    // (e.g. incompatible database).
    tauri::async_runtime::spawn(async move {
        while let Some(event) = rx.recv().await {
            match event {
                tauri_plugin_shell::process::CommandEvent::Stdout(line) => {
                    log::info!("[sidecar] {}", String::from_utf8_lossy(&line));
                }
                tauri_plugin_shell::process::CommandEvent::Stderr(line) => {
                    let text = String::from_utf8_lossy(&line);
                    log::warn!("[sidecar] {}", text);
                    if let Some(err) = parse_structured_error(&text) {
                        let mut guard = early_exit_supervisor
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if guard.is_none() {
                            *guard = Some(err);
                        }
                    }
                }
                tauri_plugin_shell::process::CommandEvent::Terminated(payload) => {
                    log::info!("[sidecar] terminated: {:?}", payload);
                    // Prefer a structured error we already captured;
                    // otherwise record the bare termination so
                    // wait_for_health stops polling immediately.
                    let mut guard = early_exit_supervisor
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if guard.is_none() {
                        *guard = Some(SidecarStartError::Generic(format!(
                            "Sidecar exited before becoming healthy (code: {:?}, signal: {:?})",
                            payload.code, payload.signal
                        )));
                    }
                    break;
                }
                _ => {}
            }
        }
    });

    // Wait for the sidecar to be healthy, but bail out early if the
    // supervisor sees a structured failure or termination. If readiness
    // fails, explicitly kill the child before returning: otherwise the
    // launcher exits while a late-starting backend remains orphaned.
    if let Err(error) = wait_for_health(port, SIDECAR_HEALTH_TIMEOUT, early_exit) {
        let _ = child.kill();
        return Err(error);
    }

    let runtime = runtime_json_path()
        .and_then(|path| read_runtime_json(&path))
        .filter(|runtime| runtime.port == port);
    let Some(runtime) = runtime else {
        let _ = child.kill();
        return Err(SidecarStartError::Generic(
            "Backend became healthy without publishing its runtime token".to_string(),
        ));
    };

    // A launch that fell back to another port keeps the saved one, so the
    // browser state stored under it returns once that port is free again.
    if let (Some(path), Some(port)) = (&port_path, port_to_remember(saved_port, port)) {
        save_port(path, port);
    }
    log::info!(
        "Startup: bundled server ready after {:.2}s",
        spawn_start.elapsed().as_secs_f64()
    );
    Ok(SidecarState::owned(child, port, runtime.token))
}

/// Send POST /api/shutdown to the sidecar for a clean exit.
/// In dev mode (child is None), this is a no-op — we don't want to
/// kill the developer's manually-started Flask server.
///
/// Returns true when no GUI client still holds the backend, i.e. the caller
/// is free to replace on-disk application files (install a pending update).
/// Returns false when another GUI client stays attached, because installing
/// would swap the packaged application out from under its running backend.
pub fn stop_sidecar(state: &SidecarState) -> bool {
    if !state.shutdown_on_exit {
        return true;
    }

    with_gui_clients_lock(|| {
        remove_gui_client(&state.client_marker);
        // A registry we cannot read may still list another live GUI client,
        // and shutting the shared backend down under its window would strand
        // it. Treat the unreadable registry conservatively, the same way
        // `other_gui_clients_attached()` does.
        match live_gui_client_pids() {
            Ok(pids) if !pids.is_empty() => {
                log::info!("Leaving Vireo backend running for another GUI client");
                return false;
            }
            Ok(_) => {}
            Err(error) => {
                log::warn!(
                    "Could not read the Vireo GUI client registry; leaving backend running: {error}"
                );
                return false;
            }
        }

        let has_child = state
            .child
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();

        let url = format!("http://127.0.0.1:{}/api/shutdown", state.port);
        let _ = ureq::post(&url)
            .header("X-Vireo-Shutdown", "1")
            .send_empty();
        // Give the sidecar a moment to shut down gracefully
        std::thread::sleep(Duration::from_millis(500));
        // Force-kill if still running
        if has_child {
            let child = state.child.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(child) = child {
                let _ = child.kill();
            }
        }
        true
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_lock_confirms_exit_only_after_the_backend_releases_it() {
        let path = std::env::temp_dir().join(format!("vireo-liveness-{}", std::process::id()));
        let owner = std::fs::File::create(&path).unwrap();
        owner.lock_exclusive().unwrap();
        assert!(runtime_lock_is_held(&path).unwrap());
        drop(owner);
        assert!(!runtime_lock_is_held(&path).unwrap());
        std::fs::remove_file(&path).unwrap();
        assert!(runtime_lock_is_held(&path).is_err());
    }

    #[test]
    fn read_runtime_json_accepts_valid_payload() {
        let dir = std::env::temp_dir().join(format!("vireo-runtime-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("runtime.json");
        std::fs::write(
            &path,
            r#"{"port":8080,"pid":123,"token":"secret","service":"ignored"}"#,
        )
        .unwrap();

        let runtime = read_runtime_json(&path).unwrap();
        assert_eq!(runtime.port, 8080);
        assert_eq!(runtime.token, "secret");
        assert_eq!(runtime.mode.as_deref(), None);

        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_dir(dir);
    }

    #[test]
    fn saved_port_is_reused_when_free() {
        let port = find_free_port().unwrap();
        assert_eq!(choose_port(Some(port), Duration::ZERO).unwrap(), port);
    }

    #[test]
    fn busy_saved_port_falls_back_to_another_port_after_the_wait() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let busy = listener.local_addr().unwrap().port();
        let start = std::time::Instant::now();
        let port = choose_port(Some(busy), Duration::from_millis(300)).unwrap();
        assert_ne!(port, busy);
        assert!(start.elapsed() >= Duration::from_millis(300));
    }

    #[test]
    fn a_fallback_port_never_replaces_the_saved_one() {
        assert_eq!(port_to_remember(None, 51234), Some(51234));
        assert_eq!(port_to_remember(Some(51234), 51234), None);
        assert_eq!(port_to_remember(Some(51234), 60001), None);
    }

    #[test]
    fn saved_port_round_trips_and_rejects_bad_contents() {
        let dir = std::env::temp_dir().join(format!("vireo-port-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("desktop-port");
        assert_eq!(read_saved_port(&path), None);
        save_port(&path, 51234);
        assert_eq!(read_saved_port(&path), Some(51234));
        for bad in ["", "0", "70000", "not a port"] {
            std::fs::write(&path, bad).unwrap();
            assert_eq!(read_saved_port(&path), None, "{bad:?}");
        }
        std::fs::write(&path, "51234\n").unwrap();
        assert_eq!(read_saved_port(&path), Some(51234));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn read_runtime_json_rejects_missing_token() {
        let dir = std::env::temp_dir().join(format!(
            "vireo-runtime-test-missing-token-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("runtime.json");
        std::fs::write(&path, r#"{"port":8080}"#).unwrap();

        assert!(read_runtime_json(&path).is_none());

        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_dir(dir);
    }

    #[test]
    fn parse_structured_error_recognizes_incompatible_database() {
        let line = r#"{"error":"incompatible_database","db_path":"/home/u/.vireo/vireo.db","reason":"no such column: classifier_model"}"#;
        match parse_structured_error(line) {
            Some(SidecarStartError::IncompatibleDatabase {
                db_path,
                reason,
                newer,
            }) => {
                assert_eq!(db_path, "/home/u/.vireo/vireo.db");
                assert!(reason.contains("classifier_model"));
                assert!(!newer);
            }
            other => panic!("expected IncompatibleDatabase, got {:?}", other),
        }
    }

    #[test]
    fn parse_structured_error_carries_newer_database_flag() {
        let line = r#"{"error":"incompatible_database","db_path":"/tmp/x.db","reason":"schema version 99 is newer than supported 8","newer":true}"#;
        match parse_structured_error(line) {
            Some(SidecarStartError::IncompatibleDatabase { newer, .. }) => assert!(newer),
            other => panic!("expected IncompatibleDatabase, got {:?}", other),
        }
    }

    #[test]
    fn parse_structured_error_defaults_newer_flag_to_false() {
        // Older sidecar builds don't emit the field at all.
        let line = r#"{"error":"incompatible_database","db_path":"/tmp/x.db","reason":"r"}"#;
        match parse_structured_error(line) {
            Some(SidecarStartError::IncompatibleDatabase { newer, .. }) => assert!(!newer),
            other => panic!("expected IncompatibleDatabase, got {:?}", other),
        }
    }

    #[test]
    fn parse_structured_error_tolerates_leading_whitespace() {
        let line = "   {\"error\":\"incompatible_database\",\"db_path\":\"/tmp/x.db\",\"reason\":\"r\"}   \n";
        assert!(matches!(
            parse_structured_error(line),
            Some(SidecarStartError::IncompatibleDatabase { .. })
        ));
    }

    #[test]
    fn parse_structured_error_ignores_log_lines() {
        assert!(parse_structured_error("INFO Vireo starting on port 8080").is_none());
        assert!(parse_structured_error("Traceback (most recent call last):").is_none());
        assert!(parse_structured_error("").is_none());
    }

    #[test]
    fn discovery_does_not_launch_a_competitor_when_a_peer_is_still_starting() {
        let lock = std::env::temp_dir().join(format!("vireo-starting-{}", std::process::id()));
        let runtime = lock.with_extension("json");
        let owner = std::fs::File::create(&lock).unwrap();
        owner.lock_exclusive().unwrap();
        assert!(matches!(
            wait_for_runtime(&runtime, &lock, Duration::ZERO),
            Err(SidecarStartError::BackendBusy)
        ));
        drop(owner);
        assert!(wait_for_runtime(&runtime, &lock, Duration::ZERO)
            .unwrap()
            .is_none());
        std::fs::remove_file(lock).unwrap();
    }

    #[test]
    fn discovery_leaves_a_mismatched_peer_alone_and_rechecks_on_retry() {
        use std::io::{BufRead, BufReader, Write};

        let lock = std::env::temp_dir().join(format!("vireo-peer-{}", std::process::id()));
        let path = lock.with_extension("json");
        let owner = std::fs::File::create(&lock).unwrap();
        owner.lock_exclusive().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            for service in ["other", "vireo", "vireo"] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = BufReader::new(&stream).lines().map(Result::unwrap);
                assert_eq!(request.next().unwrap(), "GET /api/v1/health HTTP/1.1");
                let headers: Vec<_> = request.take_while(|s| !s.is_empty()).collect();
                assert!(headers
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case("X-Vireo-Token: test-token")));
                let body = serde_json::json!({"service": service, "status": "ok"}).to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        let mut record = serde_json::json!({
            "port": port, "token": "test-token", "mode": "gui", "version": "0.1.0"
        });
        std::fs::write(&path, record.to_string()).unwrap();
        // The stamp in a stale file cannot establish a version conflict.
        assert!(matches!(
            wait_for_runtime(&path, &lock, Duration::ZERO),
            Err(SidecarStartError::BackendBusy)
        ));
        assert!(matches!(
            wait_for_runtime(&path, &lock, Duration::ZERO),
            Err(SidecarStartError::IncompatibleServer { version, .. }) if version == "0.1.0"
        ));
        assert!(runtime_lock_is_held(&lock).unwrap());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), record.to_string());

        record["version"] = env!("CARGO_PKG_VERSION").into();
        record["build_commit"] = env!("VIREO_BUILD_COMMIT").into();
        record["mode"] = "headless".into();
        std::fs::write(&path, record.to_string()).unwrap();
        let peer = wait_for_runtime(&path, &lock, Duration::ZERO)
            .unwrap()
            .unwrap();
        assert_eq!(peer.mode.as_deref(), Some("headless"));
        server.join().unwrap();
        drop(owner);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_file(lock).unwrap();
    }

    #[test]
    fn discovery_requires_both_the_version_and_the_full_startup_commit() {
        let mut stamp = serde_json::json!({
            "port": 8080, "token": "test-token", "version": env!("CARGO_PKG_VERSION"),
            "build_commit": env!("VIREO_BUILD_COMMIT")
        });
        let check = |record: &serde_json::Value| {
            serde_json::from_value::<RuntimeInfo>(record.clone())
                .unwrap()
                .check_build()
        };
        check(&stamp).unwrap();
        for version in [
            serde_json::json!("999.0.0"),
            serde_json::json!(null),
            serde_json::json!(42),
        ] {
            stamp["version"] = version;
            assert!(matches!(
                check(&stamp),
                Err(SidecarStartError::IncompatibleServer { .. })
            ));
        }
        stamp["version"] = env!("CARGO_PKG_VERSION").into();
        let commit = env!("VIREO_BUILD_COMMIT");
        let last = if commit.ends_with('0') { '1' } else { '0' };
        for build in [
            serde_json::json!(format!("{}{last}", &commit[..39])),
            serde_json::json!(&commit[..12]),
            serde_json::json!(null),
        ] {
            stamp["build_commit"] = build;
            assert!(matches!(
                check(&stamp),
                Err(SidecarStartError::IncompatibleServer { .. })
            ));
        }
    }

    #[test]
    fn parse_structured_error_recognizes_a_race_with_another_server() {
        let line = r#"{"error":"already_running","port":null,"pid":123}"#;
        assert!(matches!(
            parse_structured_error(line),
            Some(SidecarStartError::BackendBusy)
        ));
        assert!(parse_structured_error(r#"{"error":"unrelated"}"#).is_none());
    }

    #[test]
    fn parse_structured_error_maps_startup_failed_to_generic() {
        let line = r#"{"error":"startup_failed","reason":"disk full"}"#;
        match parse_structured_error(line) {
            Some(SidecarStartError::Generic(msg)) => assert!(msg.contains("disk full")),
            other => panic!("expected Generic, got {:?}", other),
        }
    }

    #[test]
    fn parse_structured_error_startup_failed_without_reason_has_fallback() {
        let line = r#"{"error":"startup_failed"}"#;
        match parse_structured_error(line) {
            Some(SidecarStartError::Generic(msg)) => assert!(!msg.is_empty()),
            other => panic!("expected Generic, got {:?}", other),
        }
    }

    #[test]
    fn read_runtime_json_preserves_mode() {
        let dir =
            std::env::temp_dir().join(format!("vireo-runtime-test-mode-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("runtime.json");
        std::fs::write(&path, r#"{"port":8080,"token":"secret","mode":"gui"}"#).unwrap();

        let runtime = read_runtime_json(&path).unwrap();
        assert_eq!(runtime.mode.as_deref(), Some("gui"));

        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_dir(dir);
    }

    #[test]
    fn wait_for_health_bounds_a_stalled_probe_by_the_startup_budget() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (_stream, _) = listener.accept().unwrap();
            std::thread::sleep(Duration::from_secs(1));
        });
        let early_exit = Arc::new(Mutex::new(None));
        let start = std::time::Instant::now();

        let error = wait_for_health(port, Duration::from_millis(100), early_exit).unwrap_err();

        assert!(matches!(error, SidecarStartError::Generic(_)));
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "a stalled HTTP response must not outlive the startup budget"
        );
        server.join().unwrap();
    }
}
