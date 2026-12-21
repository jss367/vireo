"""The stand-in classifier for the person/vehicle check.

``classify_job.candidate_subjects`` asks a classifier whether a person or
vehicle region holds an animal. The answer needs cosine scores and something
to compare the best species with (background prompts, or the other labels of
the Tree of Life), which a timm classifier does not produce. A run whose selected
classifiers are all timm models therefore borrows one installed embedding
model for that check alone, and the timm models then classify the regions it
kept like any other animal region.

Choosing the stand-in, in order:

1. No stand-in when a selected classifier is an embedding model: it runs the
   check itself.
2. The candidates are the built-in embedding models whose files are
   installed, newest first (``BioCLIP-2.5``, ``BioCLIP-2``, ``BioCLIP``). The
   check's thresholds were measured on BioCLIP scores
   (``background_match.is_recognized_animal`` and
   ``is_recognized_in_tree_of_life``), so a custom model is never borrowed.
   Nothing is downloaded.
3. The stand-in is the first candidate that can use the species list the run
   classifies against, exactly as it would if the user had selected it: the
   chosen lists, else Tree of Life where the model has those files.

The check is recorded under the stand-in's own name and label set
(``subject_candidates``), so a later run with nothing new to examine does not
load it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from classify_job.common import log
from model_manifest import KNOWN_MODELS

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from classify_job.classify_types import LabelSetMeta, ModelSpec
    from db import Database

# The run's step for the stand-in check, between detection and the first
# classifier. Defined only for a run that may borrow a model.
CHECK_STEP_ID = "candidate_check"
CHECK_STEP_LABEL = "Check person/vehicle regions for animals"

NONE_INSTALLED = "no BioCLIP model is installed to run it"
INSTALL_REMEDY = "Install one in Settings › Models and run again."
UNLISTED = "the list of installed models could not be read"
UNLISTED_REMEDY = "Open Settings › Models to check them, then run again."


def _is_embedding(spec: ModelSpec) -> bool:
    return spec.get("model_type", "bioclip") != "timm"


def needs_stand_in(selected: Sequence[ModelSpec]) -> bool:
    """Whether none of the run's selected classifiers can run the check."""
    return bool(selected) and not any(_is_embedding(spec) for spec in selected)


def stand_in_candidates(
    selected: Sequence[ModelSpec], installed: Iterable[ModelSpec] | None = None,
) -> list[ModelSpec]:
    """Installed models that may run the check for ``selected``, preferred first.

    Empty when a selected classifier runs the check itself. ``installed`` is
    the model registry's listing (``models.get_models()``, read here when
    omitted); only entries whose files are on disk count.
    """
    if not needs_stand_in(selected):
        return []
    if installed is None:
        from models import get_models

        installed = get_models()
    return installed_embedding_models(installed)


def installed_embedding_models(installed: Iterable[ModelSpec]) -> list[ModelSpec]:
    """Installed built-in BioCLIP models, newest first, for Full and region checks."""
    on_disk = {spec["id"]: spec for spec in installed if spec.get("downloaded")}
    newest_first = [
        known["id"] for known in reversed(KNOWN_MODELS) if _is_embedding(known)
    ]
    return [on_disk[model_id] for model_id in newest_first if model_id in on_disk]


@dataclass(frozen=True)
class StandIn:
    """The model borrowed for the check and the label set it answers under."""

    spec: ModelSpec
    labels_fingerprint: str
    # What ``_load_labels`` resolved for it: the species list (None in Tree
    # of Life mode) and the metadata of the lists it came from.
    labels: list[str] | None = None
    use_tol: bool = False
    label_metas: tuple[LabelSetMeta, ...] = ()

    @property
    def name(self) -> str:
        return self.spec["name"]


def resolve_labels(
    spec: ModelSpec, db: Database, *,
    labels_file: str | None, labels_files: list[str] | None,
) -> StandIn | None:
    """``spec`` with the label set it would classify under, or None.

    None means the model cannot use the run's species list: the list is
    unreadable or names nothing, or none is selected and the model has no
    Tree of Life files. Resolved by the loader a selected model goes through.
    """
    from classify_job.label_loading import _load_labels
    from labels_fingerprint import compute_fingerprint

    try:
        labels, use_tol, metas = _load_labels(
            model_type=spec.get("model_type", "bioclip"),
            model_str=spec["model_str"],
            labels_file=labels_file,
            labels_files=labels_files,
            db=db,
            model_dir=spec["weights_path"],
        )
    except (RuntimeError, OSError, ValueError) as err:
        log.info("%s cannot run the person/vehicle check: %s", spec["name"], err)
        return None
    return StandIn(
        spec, compute_fingerprint(labels),
        labels=labels, use_tol=use_tol, label_metas=tuple(metas),
    )


def choose_stand_in(
    candidates: Sequence[ModelSpec], db: Database, *,
    labels_file: str | None, labels_files: list[str] | None,
) -> StandIn | None:
    """The first of ``candidates`` that can use the run's species list."""
    for spec in candidates:
        stand_in = resolve_labels(
            spec, db, labels_file=labels_file, labels_files=labels_files,
        )
        if stand_in is not None:
            return stand_in
    return None


def select_stand_in(
    selected: Sequence[ModelSpec], db: Database, *,
    labels_file: str | None, labels_files: list[str] | None,
) -> tuple[StandIn | None, StandInReport]:
    """The stand-in for a run of ``selected`` and the report it starts with.

    The run's own classifiers are already loaded when this is asked, so a
    model registry that cannot be read costs only the check: the report
    says the models could not be listed and the run classifies without it.
    """
    try:
        candidates = stand_in_candidates(selected)
    except (OSError, ValueError):
        log.warning("Could not list models for the person/vehicle check", exc_info=True)
        return None, StandInReport(problem=UNLISTED, remedy=UNLISTED_REMEDY)
    stand_in = choose_stand_in(
        candidates, db, labels_file=labels_file, labels_files=labels_files,
    )
    if stand_in is None:
        return None, no_stand_in_report(candidates)
    return stand_in, StandInReport(model=stand_in.name)


@dataclass
class StandInReport:
    """What a run whose classifiers cannot run the check did about it.

    ``model`` is the stand-in that was chosen, None when there was none.
    ``problem`` says why no stand-in examined anything although one was
    needed (it completes "… cannot run that check and …"), with ``remedy``
    the sentence that follows it. A run with nothing new to examine has a
    ``model``, no ``problem`` and ``examined`` 0.
    """

    model: str | None = None
    examined: int = 0
    kept: int = 0
    unread: int = 0
    problem: str | None = None
    remedy: str | None = None

    def result(self) -> dict[str, object]:
        """The JSON form a job result carries.

        ``summary`` is the check step's line, for readers that show the
        result without the step tree.
        """
        return {
            "model": self.model, "examined": self.examined, "kept": self.kept,
            "unread": self.unread, "problem": self.problem,
            "summary": self.step_summary(),
        }

    def step_summary(self) -> str:
        """The check step's summary line."""
        if self.problem:
            return f"Not run: {self.problem}"
        if not self.examined and not self.unread:
            return "No person or vehicle regions to check"
        parts = [
            f"{self.model} examined {_regions(self.examined)}, "
            f"kept {self.kept} as subject{'' if self.kept == 1 else 's'}"
        ]
        if self.unread:
            parts.append(f"{self.unread} could not be read")
        return ", ".join(parts)

    def stopped_summary(self) -> str:
        """The check step's summary line when a cancel ended the check."""
        if self.examined or self.unread:
            return f"{self.step_summary()}, stopped early"
        return "Skipped (cancelled)"


def _regions(count: int) -> str:
    return f"{count:,} person/vehicle region{'' if count == 1 else 's'}"


def no_stand_in_report(candidates: Sequence[ModelSpec]) -> StandInReport:
    """The report for a run that needed a stand-in and has none to use.

    ``candidates`` are the installed models that were considered; all of
    them failed to resolve the run's species list.
    """
    if not candidates:
        return StandInReport(problem=NONE_INSTALLED, remedy=INSTALL_REMEDY)
    names = " and ".join(spec["name"] for spec in candidates)
    return StandInReport(
        problem=f"{names} cannot use the selected species list",
        remedy="Check the list in Settings › Labels.",
    )
