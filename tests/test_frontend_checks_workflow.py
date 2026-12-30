"""Keep frontend validation unconditional and enforce failures at the PR gate."""

import itertools
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("workflow", ["test.yml", "test-main.yml"])
def test_frontend_checks_run_on_every_workflow_run(workflow):
    jobs = yaml.safe_load((ROOT / ".github/workflows" / workflow).read_text())["jobs"]
    frontend = jobs["frontend"]
    assert "if" not in frontend
    assert "needs" not in frontend
    commands = [step.get("run") for step in frontend["steps"]]
    assert commands.index("npm ci") < commands.index("npm run check:frontend")


FILTERS = {
    "unit": "python",
    "lint": "python",
    "typecheck": "python",
    "e2e-smoke": "python",
    "performance": "python",
    "rust": "build",
    "native-detail": "native",
}


@pytest.fixture(scope="module")
def pr_jobs():
    return yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]


def test_unneeded_jobs_are_skipped_before_runner_allocation(pr_jobs):
    for job, flag in {**FILTERS, "website": "website"}.items():
        assert pr_jobs[job]["needs"] == "changes"
        assert pr_jobs[job]["if"] == f"needs.changes.outputs.{flag} == 'true'"
        assert flag in pr_jobs["changes"]["outputs"]
    assert set(pr_jobs["test"]["needs"]) == {"changes", "frontend", *FILTERS}
    assert pr_jobs["test"]["if"].startswith("always() && !(")
    assert pr_jobs["test"]["runs-on"] == "ubuntu-slim"


def test_windows_shards_share_one_verified_timing_snapshot(pr_jobs):
    main = yaml.safe_load((ROOT / ".github/workflows/test-main.yml").read_text())["jobs"]
    suite, publish = main["full-suite-windows"], main["windows-test-times"]
    record = next(step for step in suite["steps"] if "--record-test-times" in step.get("run", ""))
    upload = next(step for step in suite["steps"] if step.get("name") == "Upload test times")
    save = next(step for step in publish["steps"] if step.get("name") == "Save Windows test times")
    assert suite["steps"].index(record) < suite["steps"].index(upload)
    assert publish["needs"] == "full-suite-windows"
    assert publish["if"] == upload["if"]
    assert "github.ref == 'refs/heads/main'" in publish["if"]

    changes = pr_jobs["changes"]
    lookup = next(step for step in changes["steps"] if step.get("id") == "times")
    assert lookup["with"]["lookup-only"] is True
    assert save["with"]["key"].startswith(lookup["with"]["restore-keys"])
    assert changes["outputs"]["windows_times"] == "${{ steps.times.outputs.cache-matched-key }}"
    steps = pr_jobs["unit"]["steps"]
    restore = next(step for step in steps if step.get("id") == "timings")
    verify = next(step for step in steps if step.get("name") == "Verify Windows test times")
    run = next(step for step in steps if step.get("name") == "Run tests")
    assert steps.index(restore) < steps.index(verify) < steps.index(run)
    assert restore["with"]["key"] == "${{ needs.changes.outputs.windows_times }}"
    assert restore["with"]["fail-on-cache-miss"] is True and "restore-keys" not in restore["with"]
    assert "steps.timings.outputs.cache-hit != 'true'" in verify["if"]
    assert restore["if"] in run["run"] and restore["if"] in verify["if"]
    path = save["with"]["path"]
    assert upload["with"]["path"] == path
    download, merge = publish["steps"][:2]
    assert upload["with"]["name"] == download["with"]["pattern"].replace("*", "${{ matrix.shard }}")
    assert f"add {download['with']['path']}/*/{path} > {path}" in merge["run"]
    for step in (save, lookup, restore):
        assert step["with"]["path"] == path and step["with"]["enableCrossOsArchive"] is True
    assert f"hashFiles('{path}')" in save["with"]["key"] and f"hashFiles('{path}')" in verify["if"]
    assert f"--record-test-times {path}" in record["run"] and f"--shard-times {path}" in run["run"]


@pytest.fixture
def run_gate(pr_jobs):
    if sys.platform == "win32":
        pytest.skip("The PR aggregation gate runs Bash on Linux")
    step = pr_jobs["test"]["steps"][0]

    def run(flags, **overrides):
        outputs = dict.fromkeys(FILTERS.values(), "true") | flags
        results = {"changes": "success", "frontend": "success"}
        for job, flag in FILTERS.items():
            results[job] = "success" if outputs[flag] == "true" else "skipped"
        results.update(overrides)
        script = re.sub(
            r"\$\{\{ needs\.([\w-]+)\.result \}\}",
            lambda match: results[match[1]],
            step["run"],
        )
        env = os.environ.copy()
        for name, expression in step["env"].items():
            match = re.fullmatch(r"\$\{\{ needs\.changes\.outputs\.(\w+) \}\}", expression)
            assert match
            env[name] = outputs[match[1]]
        return subprocess.run(["bash", "-ec", script], capture_output=True, text=True, timeout=10, env=env)

    return run


@pytest.mark.parametrize("flags", list(itertools.product(["true", "false"], repeat=3)))
def test_gate_accepts_only_the_selected_jobs_running(run_gate, flags):
    result = run_gate(dict(zip(("python", "build", "native"), flags, strict=True)))
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("job", ["changes", "frontend", *FILTERS])
@pytest.mark.parametrize("outcome", ["failure", "cancelled", "skipped", "abandoned"])
def test_gate_rejects_missing_or_failed_required_checks(run_gate, job, outcome):
    assert run_gate({}, **{job: outcome}).returncode == 1


@pytest.mark.parametrize("flag", ["python", "build", "native"])
def test_gate_requires_an_explicit_false_to_accept_skips(run_gate, flag):
    assert run_gate({flag: ""}).returncode == 1
    assert run_gate({flag: "unknown"}).returncode == 1
    job = next(job for job, field in FILTERS.items() if field == flag)
    assert run_gate({flag: "false"}, **{job: "failure"}).returncode == 1


@pytest.mark.skipif(not shutil.which("node"), reason="Workflow conditions require Node.js")
def test_only_proven_passes_can_bypass_the_runner(pr_jobs):
    # Evaluate the actual expression over string inputs, including missing
    # outputs. GitHub allows hyphens in identifiers and evaluates always().
    script = r"""
        const { condition, cases } = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
        const expr = condition.replace(/needs\.([\w-]+)/g, 'needs["$1"]').replace("always()", "true");
        const shouldRun = new Function("needs", "github", "return " + expr);
        for (const { needs, attempt, expected } of cases) {
            if (shouldRun(needs, {run_attempt: attempt}) !== expected) throw Error(JSON.stringify({needs, attempt}));
        }
    """
    cases = []

    def check(expected, flags=None, override=None, receipt=None, delegated=False, attempt="1"):
        outputs = dict.fromkeys(FILTERS.values(), "true") | (flags or {})
        outputs["verifier"] = "true" if delegated else ""
        needs = {job: {"result": "success", "outputs": {}} for job in pr_jobs["test"]["needs"]}
        needs["changes"]["outputs"] = outputs
        for job, flag in FILTERS.items():
            if outputs[flag] != "true":
                needs[job]["result"] = "skipped"
        if override:
            needs[override[0]]["result"] = override[1]
        if receipt:
            needs[receipt[0]]["outputs"][receipt[1]] = "12345"
        cases.append({"needs": needs, "expected": expected, "attempt": attempt})

    for flags in itertools.product(["true", "false"], repeat=3):
        selection: dict[str, str] = dict(zip(("python", "build", "native"), flags, strict=True))
        check(False, selection)
        for job in pr_jobs["test"]["needs"]:
            for result in ("success", "failure", "skipped", "cancelled", ""):
                should_succeed = job not in FILTERS or selection[FILTERS[job]] == "true"
                expected = "success" if should_succeed else "skipped"
                check(result != expected, selection, (job, result))
    for flag in set(FILTERS.values()):
        for unknown in ("", "unknown"):
            check(True, {flag: unknown})
    for job in ("lint", "typecheck", "unit", "e2e-smoke"):
        for key in pr_jobs[job]["outputs"]:
            receipt = (job, key)
            check(True, receipt=receipt)
            check(False, receipt=receipt, delegated=True)
            check(True, receipt=receipt, delegated=True, attempt="2")
            check(True, receipt=receipt, delegated=True, override=("frontend", "failure"))
    subprocess.run(
        ["node", "-e", script], input=json.dumps({"condition": pr_jobs["test"]["if"], "cases": cases}),
        text=True, check=True, timeout=10,
    )


@pytest.mark.skipif(not shutil.which("node"), reason="GitHub Script requires Node.js")
def test_delegation_requires_both_pinned_checks_and_a_fresh_head(pr_jobs):
    script = r"""
        const { script } = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
        const classify = new (async () => {}).constructor("core", "context", "github", script);
        const sha = "a".repeat(40);
        const pr = { number: 2, head: {sha, repo: {full_name: "jss367/vireo"}}, labels: [], user: {login: "jss367"} };
        const context = { repo: {}, sha: "b".repeat(40), issue: {number: 2}, payload: {pull_request: pr} };
        const summary = { addHeading(){return this}, addList(){return this}, write(){} };
        async function run({app="42", attempt="1", pinned=42, test=15368, prior=0, outage=false, runNumber=8} = {}) {
            context.runNumber = runNumber;
            process.env.VERIFIER_APP_ID = app;
            process.env.GITHUB_RUN_ATTEMPT = attempt;
            const outputs = {}, messages = [];
            const core = {summary, setOutput: (k,v) => outputs[k]=v, info(){}, notice: m=>messages.push(m)};
            const required_status_checks = { enforcement_level: "non_admins", checks: [
                {context:"test", app_id:test}, {context:"Vireo verification", app_id:pinned},
            ]};
            const github = {paginate: async()=>[{filename:"vireo/foo.py"}], rest: {
                pulls:{get: async()=>({data:pr})},
                repos:{getBranch:async()=>{
                    if (outage) throw Error();
                    return {data:{protected:true,protection:{required_status_checks}}};
                }},
                checks:{listForRef:async({ref,app_id})=>{
                    if (ref!==sha || app_id!==42) throw Error();
                    return {data:{total_count:prior}};
                }},
            }};
            await classify(core, context, github);
            if (messages[0] !== "vireo-plan-v1 2 "+sha+" "+context.sha+" true false false") throw Error("plan");
            if (outputs.large_queue !== (runNumber === 9 ? "large-2" : "large")) throw Error("queue");
            if (outputs.windows_queue !== {8:"large-3", 9:"large", 10:"large-2"}[runNumber]) throw Error("windows queue");
            return outputs.verifier === true;
        }
        (async()=>{
            if (!await run() || !await run({runNumber:9}) || !await run({runNumber:10})) throw Error("expected delegation");
            for(const bad of [{app:""}, {app:"15368"}, {pinned:null}, {test:42}, {prior:1}, {attempt:"2"}, {outage:true}])
                if (await run(bad)) throw Error(JSON.stringify(bad));
        })().catch(e=>{console.error(e);process.exitCode=1});
    """
    classifier = next(step for step in pr_jobs["changes"]["steps"] if step.get("id") == "filter")
    subprocess.run(["node", "-e", script], input=json.dumps(classifier["with"]), text=True, check=True, timeout=10)
