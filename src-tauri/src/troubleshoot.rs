//! Only launch known new-chat destinations with a fixed, reviewable request.
use tauri::Url;
use tauri_plugin_opener::OpenerExt;

fn chat_link(assistant: &str, case_id: &str) -> Result<Url, String> {
    if case_id.len() != 32 || !case_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("Invalid troubleshooting reference".into());
    }
    let (destination, key) = match assistant {
        "codex" => ("codex://new", "prompt"),
        "claude" => ("claude://claude.ai/new", "q"),
        _ => return Err("Unknown assistant".into()),
    };
    let prompt = format!(
        "Investigate Vireo case {case_id} with Vireo MCP. Start with get_error_context. \
         Use only get_recent_errors, get_job_logs and get_system_health for further checks. \
         Separate evidence from guesses. Never assume photos are safe. Suggest safe next steps. \
         For a likely bug, use prepare_issue_report for my review. Do not change or submit anything."
    );
    let mut url = Url::parse(destination).map_err(|e| e.to_string())?;
    url.query_pairs_mut().append_pair(key, &prompt);
    Ok(url)
}

#[tauri::command]
pub fn open_troubleshooting_chat(
    app: tauri::AppHandle,
    assistant: String,
    case_id: String,
) -> Result<(), String> {
    let url = chat_link(&assistant, &case_id)?;
    app.opener()
        .open_url(url.as_str(), None::<&str>)
        .map_err(|_| "Could not open the assistant".to_string())
}

#[cfg(test)]
mod tests {
    use super::chat_link;

    #[test]
    fn only_fixed_chat_prompts() {
        let id = "0123456789abcdef0123456789abcdef";
        for (agent, prefix, key) in [
            ("claude", "claude://claude.ai/new?", "q"),
            ("codex", "codex://new?", "prompt"),
        ] {
            let link = chat_link(agent, id).unwrap();
            assert!(link.as_str().starts_with(prefix));
            let pairs: Vec<_> = link.query_pairs().collect();
            assert_eq!(pairs.len(), 1);
            assert_eq!(pairs[0].0, key);
            assert!(pairs[0].1.contains(id));
            assert!(pairs[0].1.contains("get_error_context"));
        }
        assert!(chat_link("https://example.org", id).is_err());
        assert!(chat_link("claude", &format!("{id}&q=other")).is_err());
        assert!(chat_link("codex", &"z".repeat(32)).is_err());
    }
}
