//! Only the desktop shell can stop its own backend and run offline cleanup.
//! Keep an independent native confirmation even if the webview calls IPC directly.
use crate::{sidecar, tray, updater, SidecarState};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use tauri::{AppHandle, Manager};
use tauri_plugin_dialog::{DialogExt, MessageDialogButtons, MessageDialogKind};
use tauri_plugin_shell::ShellExt;

static STOPPING: AtomicBool = AtomicBool::new(false);

pub fn stopping() -> bool {
    STOPPING.load(Ordering::SeqCst)
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Category {
    Models,
    Caches,
    Logs,
    Shared,
    Catalog,
}

fn confirmation(selected: &[Category]) -> String {
    let mut lines = vec!["Vireo will quit and remove the selected files."];
    for category in selected {
        lines.push(match category {
            Category::Models => "• Permanently delete downloaded model files.",
            Category::Caches => "• Permanently delete thumbnails, previews and label embeddings.",
            Category::Logs => "• Permanently delete application logs.",
            Category::Shared => "• Delete shared Hugging Face downloads. Other apps may need to download them again.",
            Category::Catalog => "• Move the catalog and settings to the Trash. You will lose access to catalog-only edits and saved views. Back up first.",
        });
    }
    lines.join("\n\n")
}

fn check_owner(app: &AppHandle) -> Result<(), String> {
    let state = app.state::<SidecarState>();
    if stopping() || state.child.lock().map_err(|e| e.to_string())?.is_none() {
        return Err("Open the installed desktop app on its own, with other Vireo windows and separately started servers closed.".into());
    }
    Ok(())
}

async fn run_helper(app: &AppHandle, request: &str) -> Result<Value, String> {
    let output = app
        .shell()
        .sidecar("vireo-server")
        .map_err(|e| e.to_string())?
        .args(["--uninstall-cleanup", request])
        .output()
        .await
        .map_err(|e| e.to_string())?;
    let result: Value = serde_json::from_slice(&output.stdout).map_err(|_| {
        "The cleanup tool did not return a valid result. Check the Vireo logs.".to_string()
    })?;
    if let Some(error) = result.get("error").and_then(Value::as_str) {
        return Err(error.into());
    }
    if !output.status.success() {
        return Err("The cleanup tool stopped unexpectedly.".into());
    }
    Ok(result)
}

#[tauri::command]
pub async fn preview_uninstall(app: AppHandle) -> Result<Value, String> {
    check_owner(&app)?;
    run_helper(&app, "preview").await
}

fn confirm_cleanup(app: &AppHandle, selected: &[Category]) -> Result<bool, String> {
    check_owner(app)?;
    if !app
        .dialog()
        .message(confirmation(selected))
        .title("Clean Up and Quit Vireo?")
        .kind(MessageDialogKind::Warning)
        .buttons(MessageDialogButtons::OkCancelCustom(
            "Clean Up and Quit".into(),
            "Cancel".into(),
        ))
        .blocking_show()
    {
        return Ok(false);
    }
    // A new job or a second GUI can appear while the dialog is open.
    updater::reserve_for_cleanup(app)?;
    STOPPING.store(true, Ordering::SeqCst);
    if let Some(poll) = app.try_state::<tray::TrayPollState>() {
        poll.stop.store(true, Ordering::Relaxed);
    }
    Ok(true)
}

#[cfg(target_os = "macos")]
fn removal_step(app: &AppHandle) -> &'static str {
    use tauri_plugin_opener::OpenerExt;
    if let Ok(exe) = std::env::current_exe() {
        if let Some(bundle) = exe
            .ancestors()
            .find(|p| p.extension().is_some_and(|ext| ext == "app"))
        {
            if app.opener().reveal_item_in_dir(bundle).is_ok() {
                return "After Vireo quits, move the selected application in Finder to the Trash.";
            }
        }
    }
    "After Vireo quits, move Vireo from Applications to the Trash."
}

#[cfg(target_os = "windows")]
fn removal_step(_: &AppHandle) -> &'static str {
    "After Vireo quits, uninstall it in Windows Settings → Apps → Installed apps."
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
fn removal_step(_: &AppHandle) -> &'static str {
    "After Vireo quits, remove the application using the same method you used to install it."
}

#[tauri::command]
pub async fn apply_uninstall(
    app: AppHandle,
    selected: Vec<Category>,
    stamp: String,
) -> Result<(), String> {
    if selected.is_empty() || selected.len() > 5 || stamp.len() != 64 {
        return Err("Review the cleanup selection again.".into());
    }
    let request = json!({"selected": selected, "stamp": stamp}).to_string();
    let handle = app.clone();
    let confirmed =
        tauri::async_runtime::spawn_blocking(move || confirm_cleanup(&handle, &selected))
            .await
            .map_err(|e| e.to_string())??;
    if !confirmed {
        return Ok(());
    }
    // Once the server is gone the page cannot recover. Always show the
    // outcome in a native dialog, including any partial failure, then exit.
    let handle = app.clone();
    let stopped = tauri::async_runtime::spawn_blocking(move || {
        sidecar::stop_sidecar(&handle.state::<SidecarState>())
    })
    .await
    .unwrap_or(false);
    let result = if stopped {
        run_helper(&app, &request).await
    } else {
        Err("Another Vireo window may still be connected. No files were removed.".into())
    };
    let (title, message, kind) = match result {
        Ok(value) if value["ok"] == true => (
            "Cleanup Complete",
            removal_step(&app).to_owned(),
            MessageDialogKind::Info,
        ),
        other => {
            let reason = other
                .err()
                .unwrap_or_else(|| "Unexpected cleanup result.".into());
            ("Cleanup Incomplete",
             format!("{reason}\n\nSome files may remain. Reopen Vireo to review Storage before removing the app."),
             MessageDialogKind::Error)
        }
    };
    let handle = app.clone();
    let _ = tauri::async_runtime::spawn_blocking(move || {
        handle
            .dialog()
            .message(message)
            .title(title)
            .kind(kind)
            .blocking_show()
    })
    .await;
    app.exit(0);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_confirmation_names_only_the_selected_consequences() {
        let ordinary = confirmation(&[Category::Models, Category::Caches, Category::Logs]);
        assert!(!ordinary.contains("catalog"));
        assert!(!ordinary.contains("shared"));
        let sensitive = confirmation(&[Category::Catalog, Category::Shared]);
        assert!(sensitive.contains("catalog-only edits"));
        assert!(sensitive.contains("Other apps"));
        assert!(serde_json::from_str::<Category>("\"/tmp/photos\"").is_err());
    }
}
