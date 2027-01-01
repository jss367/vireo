---
name: vireo-troubleshoot
description: Use for /vireo-troubleshoot, a Vireo troubleshooting case, or requests to investigate a failed or incomplete Vireo job and draft a bug report.
---

# Troubleshoot a Vireo job

Use the case reference from Jobs → Troubleshoot. If it expired or the assistant
cannot connect, ask the photographer to keep Vireo open and copy a fresh
connected prompt. A pasted summary also works without a connection. Never ask
for a runtime token, a full diagnostics download or an entire log.

1. Read the operation and outcome with `get_error_context(case_id=case_id)`.
   Compare `get_recent_errors(case_id=case_id)` with
   `get_job_logs(case_id=case_id)`. Categories come from keyword matches.
   Steps are in plan order. An empty list leaves the cause unknown.
2. When relevant, use `get_system_health(case_id=case_id)`. Current free
   space on Vireo's volumes cannot establish how much space an import
   destination had during the job. An unavailable check proves nothing about
   catalog integrity.
3. Explain what the evidence confirms, what is still uncertain and the
   safest next check. Ask one specific question if the cause is unclear.
   A copy count alone cannot establish that originals are safe. Never advise
   erasing a card or deleting files based on this summary.
4. For a likely bug, use `prepare_issue_report(case_id=case_id)`. Ask what
   the photographer expected and how to reproduce the problem. Keep guesses
   separate from observed behavior. Omit the case reference, paths, names,
   credentials and wildlife locations. Have the photographer review the
   draft in Help → Report an issue before opening a public GitHub issue.

Stay within these read-only tools for troubleshooting. Leave changes, retries
and public posting to the photographer.
