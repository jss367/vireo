mod app_paths;
mod build_commit;
mod config;
mod menu;
mod navigation;
mod recovery;
mod sidecar;
mod tray;
mod troubleshoot;
mod uninstall;
mod update_channel;
mod updater;
use sidecar::{SidecarStartError, SidecarState};
use tauri::webview::{DownloadEvent, NewWindowResponse};
use tauri::window::{ProgressBarState, ProgressBarStatus};
use tauri::{Manager, RunEvent};
use tauri_plugin_dialog::{DialogExt, MessageDialogButtons, MessageDialogKind};
use tauri_plugin_opener::OpenerExt;

const NEW_ISSUE: &str = "https://github.com/jss367/vireo/issues/new";
const INDETERMINATE_PROGRESS_FALLBACK: u64 = 10;

/// Open the given URL in the user's default web browser.
///
/// Logs failures rather than propagating them — failing to open a browser
/// shouldn't crash the app; the user can still reach the UI by clicking
/// the tray icon menu item.
fn open_in_browser(app: &tauri::AppHandle, url: &str) {
    if let Err(e) = app.opener().open_url(url, None::<&str>) {
        log::error!("Failed to open browser at {}: {}", url, e);
    } else {
        log::info!("Opened default browser at {}", url);
    }
}

fn dispatch_menu_command(app: &tauri::AppHandle, command: &str) {
    if tray::is_browser_mode(app) {
        log::warn!(
            "Native menu command '{}' ignored because Vireo is running in browser mode",
            command
        );
        return;
    }

    if let Some(window) = app.get_webview_window("main") {
        let js = format!(
            "if (window.handleNativeMenuCommand) {{ window.handleNativeMenuCommand({:?}); }}",
            command
        );
        if let Err(e) = window.eval(&js) {
            log::error!("Failed to dispatch menu command {}: {}", command, e);
        }
    }
}

fn reload_main_window(app: &tauri::AppHandle) {
    if tray::is_browser_mode(app) {
        log::warn!("Native reload ignored because Vireo is running in browser mode");
        return;
    }

    if let Some(window) = app.get_webview_window("main") {
        if let Err(e) = window.eval("window.location.reload()") {
            log::error!("Failed to reload main window: {}", e);
        }
    }
}

fn handle_download<R: tauri::Runtime>(app: &tauri::AppHandle<R>, event: DownloadEvent<'_>) -> bool {
    match event {
        DownloadEvent::Requested { url, destination } => {
            if !navigation::allow_download(app, &url) {
                return false;
            }
            log::info!(
                "Native download requested from {} to {}",
                url,
                destination.display()
            );
        }
        DownloadEvent::Finished { url, path, success } => {
            if success {
                // WKWebView does not report the completed path on macOS, so
                // retain the URL in the log even when `path` is unavailable.
                log::info!("Native download finished from {} at {:?}", url, path);
            } else {
                log::error!("Native download failed from {}", url);
            }
        }
        _ => {}
    }
    true
}

#[tauri::command]
fn get_server_port(state: tauri::State<'_, SidecarState>) -> u16 {
    state.port
}

#[tauri::command]
fn sync_navigation_shortcuts(
    app: tauri::AppHandle,
    paths: Vec<String>,
    legacy: Option<bool>,
) -> Result<(), String> {
    menu::sync_navigation_shortcuts(&app, &paths, legacy.unwrap_or(true)).map_err(|e| e.to_string())
}

// Update the OS-level progress indicator on the dock/taskbar icon.
// `progress` is 0-100 (None = clear). Tauri treats indeterminate as a normal
// bar on macOS/Linux, so use a small visible value for unknown-total phases.
#[tauri::command]
fn set_job_progress(
    window: tauri::WebviewWindow,
    progress: Option<u64>,
    indeterminate: bool,
) -> Result<(), String> {
    let (status, progress) = if indeterminate {
        // On Windows this requests the native indeterminate taskbar state.
        // On macOS/Linux Tauri treats Indeterminate as Normal, where progress
        // is a 0-100 percentage. Use 10% so unknown-total work is visible;
        // ProgressBarStatus::None remains the explicit hidden state.
        (
            ProgressBarStatus::Indeterminate,
            Some(INDETERMINATE_PROGRESS_FALLBACK),
        )
    } else if let Some(p) = progress {
        (ProgressBarStatus::Normal, Some(p.min(100)))
    } else {
        (ProgressBarStatus::None, None)
    };
    window
        .set_progress_bar(ProgressBarState {
            status: Some(status),
            progress,
        })
        .map_err(|e| e.to_string())
}

/// A downloaded update waiting for a restart, for the web UI's "Needs
/// attention" notice: its version, the jobs a restart is waiting for, and the
/// countdown before an automatic restart.
#[tauri::command]
fn update_status(app: tauri::AppHandle) -> Option<updater::UpdateStatus> {
    updater::status(&app)
}

/// Restart for the downloaded update, from the web UI's notice. It may ask
/// about running jobs in a native dialog and then installs, so it runs on a
/// blocking thread. It returns only when nothing restarted: an install failure
/// is the error, and Ok means the user chose to wait or to keep working.
#[tauri::command]
async fn restart_to_update(app: tauri::AppHandle) -> Result<(), String> {
    tauri::async_runtime::spawn_blocking(move || updater::restart_to_update(&app))
        .await
        .map_err(|error| error.to_string())?
}

#[tauri::command]
fn open_external_url(app: tauri::AppHandle, url: String) -> Result<(), String> {
    navigation::open_external_url(&app, &url)
}

/// Build the logging plugin used in BOTH dev and release builds.
///
/// Previously logging was only initialized under `cfg!(debug_assertions)`, so
/// installed builds wrote nothing to disk — every `log::` call from the sidecar
/// supervisor, updater, tray, and browser opener silently vanished, which made
/// field bugs (such as the iNaturalist quick-open failing) impossible to
/// diagnose. Now it runs everywhere, writing to the OS log directory
/// (`~/Library/Logs/com.vireo.app/Vireo.log` on macOS) and stdout.
///
/// The webview forwards its own logs and uncaught errors here via the plugin's
/// `log` command (see tauri-bridge.js), so the single file captures both the
/// Rust side and the JS side.
fn build_log_plugin<R: tauri::Runtime>() -> tauri::plugin::TauriPlugin<R> {
    use tauri_plugin_log::{RotationStrategy, Target, TargetKind};
    tauri_plugin_log::Builder::default()
        .level(log::LevelFilter::Info)
        // The plugin default is only 40 KB; match the Flask sidecar's 5 MB so a
        // real debugging session's worth of logs survives before rotating.
        .max_file_size(5 * 1024 * 1024)
        .rotation_strategy(RotationStrategy::KeepSome(3))
        .targets([
            Target::new(TargetKind::Stdout),
            Target::new(TargetKind::LogDir { file_name: None }),
        ])
        .build()
}

fn show_backend_error(window: &tauri::WebviewWindow, title: &str, message: String, exit_code: i32) {
    let app = window.app_handle().clone();
    if let Err(error) = window.show() {
        log::warn!("Could not show the Vireo window: {error}");
    }
    let _ = window.unminimize();
    let _ = window.set_focus();
    app.dialog()
        .message(message)
        .parent(window)
        .title(title)
        .kind(MessageDialogKind::Error)
        .buttons(MessageDialogButtons::OkCancelCustom(
            "Report Issue".into(),
            "Quit Vireo".into(),
        ))
        .show(move |report| {
            if report {
                open_in_browser(&app, NEW_ISSUE);
            }
            app.exit(exit_code);
        });
}

fn launch_backend(
    app: &tauri::AppHandle,
    defaults: bool,
) -> Result<SidecarState, SidecarStartError> {
    app_paths::initialize_layout().map_err(|error| {
        SidecarStartError::Generic(format!("Could not initialize Vireo storage: {error}"))
    })?;
    if cfg!(debug_assertions) {
        // The developer runs Flask separately.
        Ok(SidecarState::unmanaged(8080))
    } else {
        sidecar::start_sidecar(app, defaults)
    }
}

/// Shared by regular launches and successful recovery attempts. No menu,
/// updater or tray can issue server commands until the backend is healthy.
fn finish_startup(
    app: &tauri::AppHandle,
    state: SidecarState,
    defaults: bool,
) -> tauri::Result<()> {
    let browser_mode = !defaults && config::load_launch_config().open_in_browser();
    let port = state.port;
    app.manage(state);
    app.add_capability(update_channel::backend_capability(port))?;
    if !browser_mode && !cfg!(debug_assertions) {
        if let Some(window) = app.get_webview_window("main") {
            window.navigate(format!("http://127.0.0.1:{port}/").parse().unwrap())?;
        }
    }
    // Build and attach the native menu bar
    let menu = menu::build_menu(app)?;
    app.set_menu(menu)?;

    let sidecar = app.state::<SidecarState>();
    let port = sidecar.port;
    let token = sidecar.token.clone();
    tray::create_tray(app, port, token, browser_mode)?;

    // The main window is created with `visible: false` (see
    // tauri.conf.json) so we can decide here whether to show it
    // (classic mode) or leave it hidden (browser mode) — avoids a
    // visible flash before we'd otherwise hide it.
    if browser_mode {
        // Sidecar is healthy by this point — start_sidecar blocks
        // on /api/health in production, and in dev the developer's
        // Flask is presumed already running.
        let url = format!("http://127.0.0.1:{}", port);
        open_in_browser(app, &url);
    } else if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.set_focus();
    }

    // Background update checks (production only)
    if !cfg!(debug_assertions) {
        let update_handle = app.clone();
        std::thread::spawn(move || {
            // Let the app finish loading before first check
            std::thread::sleep(std::time::Duration::from_secs(5));
            updater::spawn_update_check(&update_handle, false);

            // Check every 24 hours
            loop {
                std::thread::sleep(std::time::Duration::from_secs(24 * 60 * 60));
                updater::spawn_update_check(&update_handle, false);
            }
        });
    }

    Ok(())
}

fn app_context() -> tauri::Context<tauri::Wry> {
    tauri::generate_context!()
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(build_log_plugin())
        .plugin(tauri_plugin_shell::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_process::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_updater::Builder::new().build())
        .setup(|app| {
            // Build the main window ourselves so the native shell, rather than
            // scattered page JavaScript, owns the external-navigation policy.
            // `create: false` in tauri.conf.json prevents Tauri from building
            // this same config before setup runs.
            let main_config = app
                .config()
                .app
                .windows
                .iter()
                .find(|config| config.label == "main")
                .ok_or("main window configuration is missing")?
                .clone();
            let navigation_app = app.handle().clone();
            let popup_app = app.handle().clone();
            let download_app = app.handle().clone();
            let main_window = tauri::WebviewWindowBuilder::from_config(app.handle(), &main_config)?
                .on_navigation(move |url| {
                    navigation::handle_navigation(&navigation_app, url)
                })
                .on_new_window(move |url, _features| {
                    navigation::handle_new_window(&popup_app, &url);
                    NewWindowResponse::Deny
                })
                .on_download(move |_webview, event| handle_download(&download_app, event))
                .build()?;

            match launch_backend(app.handle(), false) {
                Ok(state) => finish_startup(app.handle(), state, false)?,
                Err(error) => {
                    log::error!("Vireo startup failed: {error}");
                    let fallback = error.to_string();
                    if let Err(e) = recovery::show(app.handle(), error) {
                        log::error!("Could not open startup recovery: {e}");
                        show_backend_error(&main_window, "Vireo Couldn't Start", fallback, 1);
                    }
                }
            }
            Ok(())
        })
        .on_window_event(|window, event| {
            if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                if window.label() == "recovery" {
                    api.prevent_close();
                    recovery::close(window.app_handle());
                } else if window.label() == "main" {
                    // Don't close — just hide the window (minimize to tray)
                    api.prevent_close();
                    let _ = window.hide();
                }
            }
        })
        .on_menu_event(|app, event| {
            let id = event.id().0.as_str();

            if id == menu::ids::UNINSTALL {
                // Browser mode keeps the native window hidden. Cleanup needs
                // the desktop bridge to stop the server and show the result.
                if let Some(window) = app.get_webview_window("main") {
                    let port = app.state::<SidecarState>().port;
                    let url = format!("http://127.0.0.1:{port}/settings?category=storage&uninstall=1");
                    let _ = window.navigate(url.parse().unwrap());
                    let _ = window.show();
                    let _ = window.unminimize();
                    let _ = window.set_focus();
                }
                return;
            }

            if id == menu::ids::CHECK_FOR_UPDATES {
                updater::spawn_update_check(app, true);
                return;
            }

            if id == menu::ids::ASK_QUESTION {
                open_in_browser(app, "https://github.com/jss367/vireo/discussions/categories/q-a");
                return;
            }
            if id == menu::ids::REPORT_ISSUE {
                // The navbar owns the review dialog. Startup and setup pages may
                // have no navbar, and a browser-mode window cannot receive eval.
                if !tray::is_browser_mode(app) {
                    if let Some(window) = app.get_webview_window("main") {
                        let script = format!(
                            "if (document.getElementById('reportToggle')) {{
                                document.getElementById('reportToggle').click();
                            }} else {{
                                window.open('{NEW_ISSUE}');
                            }}"
                        );
                        if window.eval(&script).is_ok() {
                            return;
                        }
                    }
                }
                open_in_browser(app, NEW_ISSUE);
                return;
            }

            // "Open in Browser" — flip from the WKWebView to the user's
            // default browser at runtime. Does not persist; it's a one-shot
            // flip for this session. Routes through tray::open_ui_in_browser
            // so the runtime mode flag flips and later menu/tray actions
            // also route to the browser.
            if id == menu::ids::OPEN_IN_BROWSER {
                tray::open_ui_in_browser(app);
                return;
            }

            if id == menu::ids::VIEW_RELOAD {
                reload_main_window(app);
                return;
            }

            if let Some(command) = menu::command_for_id(id) {
                dispatch_menu_command(app, command);
                return;
            }

            // Navigation items — evaluate JS in the main webview, or in
            // browser mode open the route in the user's default browser.
            if let Some(route) = menu::route_for_id(id) {
                let address = menu::address_for_route(route);
                if tray::is_browser_mode(app) {
                    let port = app.state::<SidecarState>().port;
                    let url = format!("http://127.0.0.1:{}{}", port, address);
                    open_in_browser(app, &url);
                } else if let Some(window) = app.get_webview_window("main") {
                    // Use the same unsaved-work guards and photo context as in-app navigation.
                    let js = format!(
                        "if (window.handleNativeMenuCommand) {{ window.handleNativeMenuCommand('navigate', {route:?}); }} else {{ window.location.href = {address:?}; }}"
                    );
                    if let Err(e) = window.eval(&js) {
                        log::error!("Failed to navigate to {}: {}", route, e);
                    }
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            recovery::startup_recovery,
            uninstall::preview_uninstall,
            uninstall::apply_uninstall,
            get_server_port,
            sync_navigation_shortcuts,
            set_job_progress,
            open_external_url,
            troubleshoot::open_troubleshooting_chat,
            update_status,
            restart_to_update,
            update_channel::update_channel,
            updater::set_update_channel,
            updater::respond_update_restart,
        ])
        .build(app_context())
        .expect("error while building tauri application")
        .run(|app_handle, event| {
            if let RunEvent::Exit = event {
                if let Some(poll) = app_handle.try_state::<tray::TrayPollState>() {
                    poll.stop.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                if let Some(window) = app_handle.get_webview_window("main") {
                    let _ = window.set_progress_bar(ProgressBarState {
                        status: Some(ProgressBarStatus::None),
                        progress: None,
                    });
                }
                // Cleanup already stopped this backend. Do not send another
                // shutdown to a reused port or install a pending update.
                if uninstall::stopping() || app_handle.try_state::<SidecarState>().is_none() {
                    return;
                }
                // Only install the pending update once this process is the
                // last GUI client holding the backend. Replacing the packaged
                // application while another GUI and its sidecar are still
                // attached would leave that instance running against files
                // from a different version.
                let backend_free = app_handle
                    .try_state::<SidecarState>()
                    .map(|state| sidecar::stop_sidecar(&state))
                    .unwrap_or(true);
                if backend_free && !sidecar::other_gui_clients_attached() {
                    updater::install_pending_on_exit(app_handle);
                }
            }
        });
}
