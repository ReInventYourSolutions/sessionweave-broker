"""The coordinator template validates on every kind of machine it is meant for."""
from __future__ import annotations

import pytest

from sessionweave.definitions import DefinitionError, coordinator_template, validate_definition
from sessionweave.machines import Machine


def _machine(mode: str, ceiling: str) -> Machine:
    return Machine(account_id="acc", launcher_key="lk_" + "0" * 32, machine="m", mode=mode,
                   ceiling=ceiling, capabilities=["definitions"], sandbox="bwrap", run_as=False,
                   platform="linux", prereqs=[], first_seen=0, last_seen=0)


@pytest.mark.parametrize("mode, ceiling", [("local", "/srv/app"), ("root", "/")])
@pytest.mark.parametrize("runtime, model", [("opencode", "opencode/big-pickle"),
                                            ("claude", None), ("cline", None)])
def test_template_validates_without_problems(mode: str, ceiling: str, runtime: str,
                                             model: str | None) -> None:
    d = coordinator_template(workdir="/srv/app", runtime=runtime, model=model)
    out = validate_definition(d, _machine(mode, ceiling))
    assert out["coordinator_capable"] is True and out["kind"] == "observer"
    assert out["id"] == "coordinator" and out["domain"] == "sessionweave"
    assert out["role"] == "coordinator"
    assert out["access"]["files"]["write"] == [] and out["access"]["network"] == "none"
    assert out["access"]["commands"]["mode"] == "none"
    assert out["approval"] == {"mode": "auto", "types": []}
    assert out["max_instances"] == 4 and "coordinator" in out["instructions"].lower()
    assert "timed_out" in out["instructions"]


def test_observer_may_be_coordinator_capable() -> None:
    d = coordinator_template(workdir="/srv/app")
    assert d["kind"] == "observer" and d["coordinator_capable"] is True


@pytest.mark.parametrize("workdir", ["srv/app", "", "/srv/../etc", "/srv/app/"])
def test_template_rejects_bad_workdir(workdir: str) -> None:
    with pytest.raises(DefinitionError):
        coordinator_template(workdir=workdir)


def test_template_rejects_unknown_runtime() -> None:
    with pytest.raises(DefinitionError):
        coordinator_template(workdir="/srv/app", runtime="nope")


def test_template_with_run_as_validates_on_a_root_launcher_running_as_root() -> None:
    machine = _machine("root", "/")
    machine.run_as = True
    with pytest.raises(DefinitionError):  # an observer there needs run_as
        validate_definition(coordinator_template(workdir="/srv/app"), machine)
    out = validate_definition(coordinator_template(workdir="/srv/app", run_as="coord"), machine)
    assert out["run_as"] == "coord" and out["kind"] == "observer"


@pytest.mark.parametrize("run_as", ["root", "sessionweave", "Bad User", ""])
def test_template_rejects_bad_run_as(run_as: str) -> None:
    if run_as == "":
        assert "run_as" not in coordinator_template(workdir="/srv/app", run_as=None)
        return
    with pytest.raises(DefinitionError):
        coordinator_template(workdir="/srv/app", run_as=run_as)
