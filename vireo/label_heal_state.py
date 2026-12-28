"""Which background ``label_descriptions.json`` heals ran, and when to retry.

``timm_classifier`` starts the heals and records each verdict here.
``models.download_model`` clears the verdicts when the user clicks Repair.
Keeping the record apart from both lets ``models`` reset it without importing
the classifier, which itself loads its files through ``models``.
"""

import threading

# Bounded retry for the background label_descriptions.json heal.
#
# Keyed by (model_str, installation generation) rather than model_str
# alone: removing the model in Settings and re-downloading it produces a
# *different installation*, and the previous installation's verdict must
# not carry over. Without the generation, a "failed" would suppress the
# heal for a fresh download that could now succeed, and a "done" would
# suppress it for a fresh download whose optional-file fetch did not
# supply label_descriptions.json — leaking scientific names until the
# user restarts Vireo. Vireo repairs its own broken model state; "restart
# the app" is not a fix.
#
# ``_HEAL_MAX_ATTEMPTS`` caps *both* "failed" and "done" retries. A
# permanent "failed" block would strand the installation whenever the
# first probe happened to run while HF was unreachable: connectivity
# comes back, but no later classifier construction re-probes, and
# Settings Repair does not reliably recover this state either (verified
# required artifacts are skipped, so the installation generation does not
# change). Allowing up to _HEAL_MAX_ATTEMPTS probes per installation
# bounds the network cost of a persistent outage to a small burst rather
# than a probe per classify job, while still letting a transient outage
# self-recover. A "done" entry does not block either, because reaching
# this function at all means the file is missing or unusable again
# (callers only spawn when the read came back None) — the recorded
# "done" is contradicted by the disk, and the same attempt cap keeps a
# pathological "heal reports success but the file stays unusable" state
# from firing a network probe per classify job.
#
# Once that burst is spent, failures switch from "immediate retry" to
# "rate-limited retry" rather than to "never again". Three probes are a
# few seconds of a genuine outage; connectivity often returns minutes or
# hours later, and stopping there would still leak raw scientific names
# for the life of the installation with no in-app remedy — Repair leaves
# already-verified required artifacts alone, so the installation
# generation this state is keyed to never changes. So each further
# consecutive failure doubles the wait, capped at
# _HEAL_RETRY_MAX_SECONDS. The retry count past the burst is deliberately
# unbounded: bounded *rate*, not bounded *attempts*. At the cap this is
# one probe an hour on a background thread.
#
# "done" is not rate-limited this way — it is capped outright, because a
# heal that keeps reporting success while the file stays unusable is a
# bug, not a network condition, and waiting longer cannot fix it.
_HEAL_MAX_ATTEMPTS = 3
_HEAL_RETRY_BASE_SECONDS = 60.0
_HEAL_RETRY_MAX_SECONDS = 3600.0
_HEAL_LOCK = threading.Lock()
_HEAL_STATE: dict = {}  # heal key -> "in_flight" | "done" | "failed"
_HEAL_ATTEMPTS: dict = {}  # heal key -> int
_HEAL_FAILURES: dict = {}  # heal key -> consecutive failure count
_HEAL_RETRY_AT: dict = {}  # heal key -> monotonic deadline for the next try
_HEAL_THREADS: dict = {}  # model_str -> threading.Thread (kept for tests)


def reset_label_desc_heal_state(model_str=None):
    """Forget recorded heal verdicts so the next construction retries.

    Called by ``models.download_model``, i.e. when the user clicks Repair
    in Settings → Models. Repair means "try this again": a spent attempt
    budget or an open backoff window is invisible to the user, so
    honouring the button they just pressed means clearing both. Without
    this, a verdict recorded during an outage survives Repair entirely —
    Repair skips required artifacts that already verify, so the
    installation generation the verdict is keyed to never changes and
    the user has no in-app way back to correct common names.

    ``model_str=None`` clears every model. In-flight entries are left
    alone: their worker is about to record its own verdict, and dropping
    the marker would let a duplicate worker start alongside it.
    """
    with _HEAL_LOCK:
        keys = [
            k for k in list(_HEAL_STATE)
            if (model_str is None or k[0] == model_str)
            and _HEAL_STATE.get(k) != "in_flight"
        ]
        for k in keys:
            _HEAL_STATE.pop(k, None)
            _HEAL_ATTEMPTS.pop(k, None)
            _HEAL_FAILURES.pop(k, None)
            _HEAL_RETRY_AT.pop(k, None)
