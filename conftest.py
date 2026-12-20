"""Keep the same import paths in pytest and the crash-recovery subprocesses."""

import os

import pytest


@pytest.fixture(scope="session", autouse=True)
def child_pythonpath(pytestconfig):
    paths = pytestconfig.getini("pythonpath")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PYTHONPATH", os.pathsep.join(map(str, paths)), prepend=os.pathsep)
        yield
