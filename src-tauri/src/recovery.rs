//! Only a failed launch creates this local window. Its controls do not
//! depend on the HTTP server, a working catalog or the regular navbar.
use crate::{finish_startup, launch_backend, SidecarStartError, SidecarState};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use tauri::{AppHandle, Manager, WebviewUrl, WebviewWindow, WebviewWindowBuilder};
use tauri_plugin_clipboard_manager::ClipboardExt;
use tauri_plugin_dialog::{DialogExt, MessageDialogButtons, MessageDialogKind};
use tauri_plugin_opener::OpenerExt;
use tauri_plugin_shell::ShellExt;

struct Recovery {
    failure: Mutex<SidecarStartError>,
    busy: AtomicBool,
}

pub fn show(app: &AppHandle, failure: SidecarStartError) -> tauri::Result<()> {
    app.manage(Recovery {
        failure: Mutex::new(failure),
        busy: AtomicBool::new(false),
    });
    WebviewWindowBuilder::new(
        app,
        "recovery",
        WebviewUrl::App("recovery/index.html".into()),
    )
    .title("Vireo — Startup Recovery")
    .inner_size(770.0, 740.0)
    .min_inner_size(470.0, 480.0)
    .center()
    .on_navigation(local_page)
    .on_new_window(|_, _| tauri::webview::NewWindowResponse::Deny)
    .build()?;
    Ok(())
}

fn local_page(url: &tauri::Url) -> bool {
    matches!(
        (url.scheme(), url.host_str()),
        ("tauri", Some("localhost")) | ("http" | "https", Some("tauri.localhost"))
    ) && url.path() == "/recovery/index.html"
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
}

pub fn close(app: &AppHandle) {
    if app.try_state::<SidecarState>().is_none()
        && app
            .try_state::<Recovery>()
            .is_some_and(|state| !state.busy.load(Ordering::SeqCst))
    {
        app.exit(1);
    }
}

fn guidance_for(message: &str) -> (&'static str, &'static str) {
    if message.contains("storage migration is unfinished") {
        ("Storage migration incomplete", "Vireo paused startup to protect your data. Finish or roll back the storage migration before trying again. Open Technical details for the recovery commands.")
    } else if message.contains("no space left")
        || message.contains("disk full")
        || message.contains("disk is full")
    {
        (
            "Disk full",
            "Free some space on the drive holding your Vireo catalog, then retry startup.",
        )
    } else if message.contains("permission denied") || message.contains("access is denied") {
        ("Access denied", "Check that Vireo can read and write its data folder. Review the location in Technical details, then try again.")
    } else if message.contains("database is locked") || message.contains("another instance") {
        (
            "Catalog busy",
            "Quit other copies of Vireo and wait for them to close, then retry startup.",
        )
    } else if message.contains("did not become healthy") {
        ("Startup timed out", "Check that your drives are connected. Retry startup and open the logs if it times out again.")
    } else if message.contains("malformed") && message.contains("database") {
        ("Catalog unreadable", "Keep the original catalog. Review the available backups and contact support if Vireo cannot preserve the current catalog.")
    } else {
        ("Startup failed", "Check that your drives are connected and have free space, then try again. If a setting caused the problem, try temporary defaults.")
    }
}

fn describe(error: &SidecarStartError) -> Value {
    let (category, guidance) = match error {
        SidecarStartError::IncompatibleDatabase { newer: true, .. } => (
            "Newer catalog",
            "A newer version of Vireo created this catalog. Update Vireo to open it. Keep the original file in place.",
        ),
        SidecarStartError::IncompatibleDatabase { newer: false, .. } => (
            "Older catalog",
            "This catalog is too old for a direct upgrade. Keep the original file and review compatible backups or contact support.",
        ),
        SidecarStartError::BackendBusy => (
            "Catalog busy",
            "Another Vireo process is using the catalog. It may still be upgrading your library. Give it a few minutes, then choose Retry startup.",
        ),
        SidecarStartError::IncompatibleServer { .. } => (
            "Vireo needs a matching server",
            "Wait for any jobs to finish, then quit the other copy of Vireo or stop its background server. If a service keeps restarting it, pause that service. Choose Retry startup to check again.",
        ),
        SidecarStartError::Generic(message) => guidance_for(&message.to_ascii_lowercase()),
    };
    // Build the clipboard text from a closed set of fields. The separate
    // on-screen technical detail can contain paths and arbitrary stderr.
    let summary = format!(
        "Vireo {} · {} ({})\nStartup recovery · {category}",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    json!({"category": category, "guidance": guidance, "detail": error.to_string(), "summary": summary,
           "serverMismatch": matches!(error, SidecarStartError::IncompatibleServer { .. }),
           "newer": matches!(error, SidecarStartError::IncompatibleDatabase { newer: true, .. })})
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Action {
    Status,
    Retry,
    Defaults,
    Logs,
    Copy,
    Report,
    Download,
    Backups,
    Folder,
    Restore,
    Quit,
}

async fn helper(app: &AppHandle, name: Option<&str>) -> Result<Value, String> {
    let request = json!(name).to_string();
    let output = app
        .shell()
        .sidecar("vireo-server")
        .map_err(|e| e.to_string())?
        .args(["--startup-recovery", &request])
        .output()
        .await
        .map_err(|e| e.to_string())?;
    let result: Value = serde_json::from_slice(&output.stdout).map_err(|_| {
        "The offline catalog tool did not respond. Open the backup folder to inspect the files."
    })?;
    if let Some(error) = result["error"].as_str() {
        return Err(error.into());
    }
    if !output.status.success() {
        return Err("The offline catalog tool stopped unexpectedly. Check the logs.".into());
    }
    Ok(result)
}

async fn retry(window: &WebviewWindow, defaults: bool) -> Result<Value, String> {
    let app = window.app_handle();
    let handle = app.clone();
    let result = tauri::async_runtime::spawn_blocking(move || launch_backend(&handle, defaults))
        .await
        .map_err(|e| e.to_string())?;
    match result {
        Ok(state) => {
            if let Err(error) = finish_startup(app, state, defaults) {
                log::error!("Failed to finish startup: {error}");
                crate::show_backend_error(window, "Vireo Couldn't Start", error.to_string(), 1);
            } else {
                window.destroy().map_err(|e| e.to_string())?;
            }
            Ok(Value::Null)
        }
        Err(error) => {
            log::error!("Startup retry failed: {error}");
            let info = describe(&error);
            *app.state::<Recovery>()
                .failure
                .lock()
                .map_err(|e| e.to_string())? = error;
            Ok(info)
        }
    }
}

async fn restore(window: &WebviewWindow, name: String) -> Result<Value, String> {
    if name.is_empty() || name.contains(['/', '\\']) || name.chars().any(char::is_control) {
        return Err("Choose a listed backup.".into());
    }
    let dialog = window.app_handle().dialog()
        .message(format!("Restore the catalog from “{name}” on the next launch?\n\nThis replaces the current catalog, including ratings, edits and saved views. Changes made since this backup will be in a separate Before restore copy. Original photos are unchanged."))
        .title("Restore Vireo Catalog").parent(window)
        .kind(MessageDialogKind::Warning)
        .buttons(MessageDialogButtons::OkCancelCustom("Prepare Restore".into(), "Cancel".into()));
    let confirmed = tauri::async_runtime::spawn_blocking(move || dialog.blocking_show())
        .await
        .map_err(|e| e.to_string())?;
    if !confirmed {
        return Ok(json!({"staged": false}));
    }
    helper(window.app_handle(), Some(&name)).await
}

#[tauri::command]
pub async fn startup_recovery(
    window: WebviewWindow,
    action: Action,
    name: Option<String>,
) -> Result<Value, String> {
    let app = window.app_handle();
    if window.label() != "recovery" || app.try_state::<SidecarState>().is_some() {
        return Err("Startup recovery is unavailable.".into());
    }
    let state = app.try_state::<Recovery>().ok_or("No failed launch.")?;
    if state.busy.swap(true, Ordering::SeqCst) {
        return Err("Wait for the current recovery step to finish.".into());
    }
    let result = run(&window, action, name).await;
    state.busy.store(false, Ordering::SeqCst);
    result
}

async fn run(
    window: &WebviewWindow,
    action: Action,
    name: Option<String>,
) -> Result<Value, String> {
    let app = window.app_handle();
    let state = app.state::<Recovery>();
    let status = describe(&*state.failure.lock().map_err(|e| e.to_string())?);
    if status["serverMismatch"] == true
        && matches!(action, Action::Defaults | Action::Backups | Action::Restore)
    {
        return Err("Stop the other Vireo server and retry startup first.".into());
    }
    match action {
        Action::Status => return Ok(status),
        Action::Retry => return retry(window, false).await,
        Action::Defaults => return retry(window, true).await,
        Action::Backups => return helper(app, None).await,
        Action::Restore => {
            if status["newer"] == true {
                return Err("Update Vireo before restoring a catalog.".into());
            }
            return restore(window, name.ok_or("Choose a backup.")?).await;
        }
        Action::Copy => app
            .clipboard()
            .write_text(status["summary"].as_str().unwrap_or_default())
            .map_err(|e| e.to_string())?,
        Action::Download => app
            .opener()
            .open_url("https://vireo.photo/download/", None::<&str>)
            .map_err(|e| e.to_string())?,
        Action::Report => app
            .opener()
            .open_url("https://github.com/jss367/vireo/issues/new", None::<&str>)
            .map_err(|e| e.to_string())?,
        Action::Logs | Action::Folder => {
            let path = if matches!(action, Action::Logs) {
                app.path().app_log_dir().map_err(|e| e.to_string())?
            } else {
                crate::app_paths::default_path("data")
                    .ok_or("Vireo data folder not found.")?
                    .join("backups")
            };
            if !path.is_dir() {
                return Err("This folder does not exist yet.".into());
            }
            app.opener()
                .open_path(path.to_string_lossy().into_owned(), None::<&str>)
                .map_err(|e| e.to_string())?;
        }
        Action::Quit => app.exit(1),
    }
    Ok(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_packaged_recovery_page() {
        for url in [
            "tauri://localhost/recovery/index.html",
            "http://tauri.localhost/recovery/index.html",
            "https://tauri.localhost/recovery/index.html",
        ] {
            assert!(local_page(&url.parse().unwrap()));
        }
        for url in [
            "https://example.org/recovery/index.html",
            "http://127.0.0.1:8080/recovery/index.html",
            "tauri://localhost/other",
            "http://tauri.localhost:8000/recovery/index.html",
        ] {
            assert!(!local_page(&url.parse().unwrap()));
        }
    }

    #[test]
    fn diagnostics_exclude_raw_details_even_for_unrecognized_errors() {
        for (message, category) in [
            ("No space left on device", "Disk full"),
            ("database is locked", "Catalog busy"),
            ("Permission denied", "Access denied"),
            (
                "Sidecar did not become healthy within 30s",
                "Startup timed out",
            ),
            ("could not initialize", "Startup failed"),
        ] {
            let info = describe(&SidecarStartError::Generic(format!(
                "{message} /private/name token=secret"
            )));
            assert_eq!(info["category"], category);
            assert!(info["detail"].as_str().unwrap().contains("/private/name"));
            let summary = info["summary"].as_str().unwrap();
            assert!(!summary.contains("private") && !summary.contains("secret"));
        }
    }

    #[test]
    fn busy_backend_suggests_waiting_for_the_upgrade() {
        let info = describe(&SidecarStartError::BackendBusy);
        assert_eq!(info["category"], "Catalog busy");
        assert!(info["guidance"].as_str().unwrap().contains("Retry startup"));
    }

    #[test]
    fn incompatible_server_identifies_both_builds_and_explains_automatic_restarts() {
        let info = describe(&SidecarStartError::IncompatibleServer {
            port: 12345,
            version: "0.1.0".into(),
            build: "123456789abc".into(),
        });
        assert_eq!(info["serverMismatch"], true);
        assert_eq!(info["newer"], false);
        let detail = info["detail"].as_str().unwrap();
        assert!(detail.contains(env!("CARGO_PKG_VERSION")));
        assert!(detail.contains("port 12345"));
        assert!(detail.contains("0.1.0"));
        assert!(detail.contains("123456789abc"));
        let guidance = info["guidance"].as_str().unwrap();
        assert!(guidance.contains("jobs"));
        assert!(guidance.contains("service"));
        assert!(guidance.contains("Retry startup"));
        assert!(!info["summary"].as_str().unwrap().contains("123456789abc"));
    }

    #[test]
    fn newer_catalog_requires_update() {
        let info = describe(&SidecarStartError::IncompatibleDatabase {
            newer: true,
            db_path: "/private/library".into(),
            reason: "New schema".into(),
        });
        assert_eq!(info["newer"], true);
        assert!(info["guidance"].as_str().unwrap().contains("Update Vireo"));
        assert!(!info["summary"].as_str().unwrap().contains("private"));
    }
}
