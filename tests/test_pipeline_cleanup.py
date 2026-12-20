"""Failures gathering diagnostics must not leave owned test servers behind."""
from tests.test_webots_pipeline_live import cleanup_container


def test_diagnostic_timeout_still_removes_only_the_owned_container():
    calls = []
    def command(*args):
        calls.append(args)
        if args[1] == "inspect":
            raise TimeoutError("daemon delayed")
        return "removed"
    report = {"passed": False, "cleanup_errors": []}
    cleanup_container("fleet-webots-owned-run", "kafka", report, command)
    assert calls[-1] == ("docker", "rm", "-f", "-v", "fleet-webots-owned-run")
    assert len(report["cleanup_errors"]) == 1


def test_removal_failure_is_reported_and_not_silently_called_clean():
    def command(*args):
        if args[1] == "inspect":
            return '{"OOMKilled": true}'
        if args[1] == "rm":
            raise TimeoutError("removal delayed")
        return "test log"
    report = {"passed": True, "cleanup_errors": []}
    cleanup_container("fleet-webots-owned-run", "kafka", report, command)
    assert report["passed"] is False
    assert report["cleanup_errors"] == ["kafka removal: removal delayed"]
