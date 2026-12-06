"""The declared meshcore SDK constraint pins one fork commit directly."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[1]

_FORK_URL_PREFIX = "git+https://github.com/jeremiah-k/meshcore_py.git@"
_COMMIT = re.compile(r"^[0-9a-f]{40}$")


def _meshcore_requirement() -> Requirement:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))[
        "project"
    ]
    (requirement,) = [
        Requirement(raw)
        for raw in project["dependencies"]
        if Requirement(raw).name == "meshcore"
    ]
    return requirement


def test_requirement_pins_one_full_fork_commit():
    """The requirement is a direct reference naming the fork and one commit.

    A branch name would let a moved branch change an install silently, and
    a short commit would not identify the revision; the pin carries the
    full 40-hex commit instead.
    """
    requirement = _meshcore_requirement()
    assert requirement.url is not None, requirement
    assert not requirement.specifier, requirement
    assert requirement.url.startswith(_FORK_URL_PREFIX), requirement
    commit = requirement.url[len(_FORK_URL_PREFIX) :]
    assert _COMMIT.fullmatch(commit), requirement
