# Agent skills for Vireo

Connect your assistant under **Settings → Integrations → AI assistants**.
Vireo ships the guides below with its MCP server. Ask for the task in plain
language. The server directs the assistant to call `get_workflow_guide()`
to list guides or `get_workflow_guide(name="vireo-export")` to read one.
Troubleshooting cases include their instructions in `get_error_context`.
No separate installation is required. See the [connection guide](../docs/headless-api.md).

| Skill | What it does |
| --- | --- |
| [vireo-import](vireo-import/SKILL.md) | Guides an import, verifies delivery and reviews the requested parts of a recorded batch. |
| [vireo-export](vireo-export/SKILL.md) | Compares edits and alternatives, previews metadata and verifies exported files. |
| [vireo-audit-subjects](vireo-audit-subjects/SKILL.md) | Checks subject regions, measurements and species evidence in Highlights. |
| [vireo-adjudicate-bursts](vireo-adjudicate-bursts/SKILL.md) | Compares the frames of a folder's bursts at 1:1 and records picks and rejects with reasons. |
| [vireo-troubleshoot](vireo-troubleshoot/SKILL.md) | Investigates a failed or incomplete job and drafts a privacy-conscious bug report. |
| [vireo-species-views](vireo-species-views/SKILL.md) | Chooses distinct views of a species from a recent outing, edits them for detail, and uses the photographer’s export settings. |

## Optional installation for direct invocation

To install a skill for direct use, link it into your assistant’s skills directory so it
stays current with the checkout:

```bash
ln -s /path/to/vireo/skills/vireo-adjudicate-bursts ~/.claude/skills/   # Claude Code
ln -s /path/to/vireo/skills/vireo-adjudicate-bursts ~/.codex/skills/    # Codex
```

## Shared guidance and personal preferences

Keep reusable procedures here. Read choices such as a destination, location
metadata, transfer order and review scope from the request or saved settings.
Keep personal defaults, private reference photos, publishing conventions and
developer routines in your own instructions. Personal skills can load a shared
guide by name and add those choices without copying the guide.

## Writing a skill

- Name the folder after the skill, in lowercase words joined by hyphens, and
  repeat the name in the `SKILL.md` frontmatter. Register the name in
  `WORKFLOW_GUIDES` in `vireo/mcp_server.py`. Include the requests that
  should trigger the skill in its `description` and update the MCP server
  instructions to help connected assistants find it.
- Write tool calls as code: `burst(photo_id=...)`. `vireo/tests/test_skills.py`
  checks that each one names a real tool and real parameters.
- Call tools rather than HTTP routes. When a step has no tool, add the tool.
- Write for any photographer and any assistant: no personal names, folders or
  catalog ids.
