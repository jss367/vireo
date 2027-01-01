//! The desktop update preference belongs to the installation, across catalogs.
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tauri::{AppHandle, Manager};
use tauri_plugin_updater::{Updater, UpdaterExt};

#[derive(Debug, PartialEq, Eq, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Channel {
    Stable,
    Beta,
    Alpha,
}

impl Channel {
    pub fn label(self) -> &'static str {
        match self {
            Self::Stable => "Stable",
            Self::Beta => "Beta",
            Self::Alpha => "Alpha",
        }
    }

    fn endpoint(self) -> &'static str {
        match self {
            Self::Stable => "https://vireo.photo/updates/stable.json",
            Self::Beta => "https://vireo.photo/updates/beta.json",
            Self::Alpha => "https://vireo.photo/updates/alpha.json",
        }
    }

    fn read(path: &Path) -> Result<Self, String> {
        match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| e.to_string()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::Stable),
            Err(e) => Err(e.to_string()),
        }
    }

    fn write(self, path: &Path) -> std::io::Result<()> {
        let temp = path.with_extension(format!("{}.tmp", std::process::id()));
        std::fs::write(&temp, serde_json::to_vec(&self)?)?;
        std::fs::rename(temp, path)
    }

    pub fn save(self, app: &AppHandle) -> Result<(), String> {
        let dir = config_dir(app)?;
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        self.write(&dir.join(FILE)).map_err(|e| e.to_string())
    }
}

const FILE: &str = "update-channel.json";

fn config_dir(app: &AppHandle) -> Result<PathBuf, String> {
    app.path().app_config_dir().map_err(|e| e.to_string())
}

/// Tauri treats the packaged app's HTTP backend as a remote origin.
/// Grant the main window's desktop commands, including the channel commands,
/// only to the main window on its selected port.
pub fn backend_capability(port: u16) -> tauri::ipc::CapabilityBuilder {
    tauri::ipc::CapabilityBuilder::new("backend-main")
        .window("main")
        .local(false)
        .remote(format!("http://127.0.0.1:{port}/*"))
        .permission("allow-local-main")
        .permission("allow-update-channel")
}

#[tauri::command]
pub fn update_channel(app: AppHandle) -> Result<Channel, String> {
    Channel::read(&config_dir(&app)?.join(FILE))
}

pub fn updater(
    app: &AppHandle,
    timeout: std::time::Duration,
) -> Result<(Channel, Updater), Box<dyn std::error::Error>> {
    let channel = update_channel(app.clone())?;
    // Keep Tauri's strictly-newer version comparison and signature verification.
    let updater = app
        .updater_builder()
        .timeout(timeout)
        .endpoints(vec![channel.endpoint().parse()?])?
        .build()?;
    Ok((channel, updater))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_commands_are_available_only_to_the_expected_window_and_backend() {
        use tauri::ipc::Origin;
        let mut context = crate::app_context();
        let acl = context.runtime_authority_mut();
        acl.add_capability(backend_capability(54321)).unwrap();
        let allowed = |command, window, origin: &Origin| {
            acl.resolve_access(command, window, window, origin)
                .is_some()
        };
        let backend = |port: u16| Origin::Remote {
            url: format!("http://127.0.0.1:{port}/settings?category=browsing")
                .parse()
                .unwrap(),
        };
        for command in ["update_channel", "set_update_channel"] {
            assert!(allowed(command, "main", &backend(54321)));
            assert!(allowed(command, "main", &Origin::Local));
            assert!(!allowed(command, "main", &backend(54322)));
            assert!(!allowed(command, "recovery", &backend(54321)));
        }
        // The packaged main window runs on the backend origin, so its existing
        // desktop commands must stay available there too.
        for command in [
            "update_status",
            "restart_to_update",
            "respond_update_restart",
            "preview_uninstall",
            "apply_uninstall",
            "get_server_port",
            "sync_navigation_shortcuts",
            "set_job_progress",
            "open_external_url",
            "open_troubleshooting_chat",
        ] {
            assert!(allowed(command, "main", &backend(54321)));
            assert!(allowed(command, "main", &Origin::Local));
            assert!(!allowed(command, "main", &backend(54322)));
            assert!(!allowed(command, "recovery", &backend(54321)));
        }
        assert!(allowed("startup_recovery", "recovery", &Origin::Local));
        assert!(!allowed("startup_recovery", "main", &backend(54321)));
    }

    #[test]
    fn installation_defaults_to_stable_and_only_accepts_known_channels() {
        let path = std::env::temp_dir().join(format!("vireo-channel-{}.json", std::process::id()));
        assert_eq!(Channel::read(&path).unwrap(), Channel::Stable);
        for channel in [Channel::Alpha, Channel::Beta, Channel::Stable] {
            channel.write(&path).unwrap();
            assert_eq!(Channel::read(&path).unwrap(), channel);
            let name = serde_json::to_value(channel).unwrap();
            assert_eq!(
                channel.endpoint(),
                format!(
                    "https://vireo.photo/updates/{}.json",
                    name.as_str().unwrap()
                )
            );
        }
        std::fs::write(&path, br#""https://example.com""#).unwrap();
        assert!(Channel::read(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }
}
