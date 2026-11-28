import subprocess
import sys
from pathlib import Path

import pytest

COMMANDS = [
    ("preservation", "validate"),
    ("preservation", "execute"),
    ("backup", "validate"),
    ("backup", "execute"),
    ("backup", "finalize"),
]


def run_distillery_cli(*args):
    cmd = [sys.executable, str(Path(__file__).parents[1] / "distillery.py"), *args]
    return subprocess.run(cmd, capture_output=True, text=True)


def test_help_shows_both_workflows():
    result = run_distillery_cli("--help")
    assert result.returncode == 0
    assert "usage:" in result.stdout.lower()
    assert "preservation" in result.stdout
    assert "backup" in result.stdout


def test_missing_workflow_shows_error():
    result = run_distillery_cli()
    assert result.returncode != 0
    assert "usage:" in result.stderr.lower() or "usage:" in result.stdout.lower()
    assert (
        "the following arguments are required: workflow"
        in (result.stderr + result.stdout).lower()
    )


@pytest.mark.parametrize("workflow", ["preservation", "backup"])
def test_missing_command_shows_error(workflow):
    result = run_distillery_cli(workflow)
    assert result.returncode != 0
    assert (
        "the following arguments are required: command"
        in (result.stderr + result.stdout).lower()
    )


@pytest.mark.parametrize(("workflow", "command"), COMMANDS)
def test_command_help_works(workflow, command):
    result = run_distillery_cli(workflow, command, "--help")
    assert result.returncode == 0
    assert "usage:" in result.stdout.lower()
    assert "--context" in result.stdout


@pytest.mark.parametrize(("workflow", "command"), COMMANDS)
def test_command_requires_context(workflow, command):
    result = run_distillery_cli(workflow, command)
    assert result.returncode != 0
    assert (
        "the following arguments are required: --context"
        in (result.stderr + result.stdout).lower()
    )


@pytest.mark.parametrize("command", ["validate", "execute"])
def test_a_command_without_its_workflow_is_rejected(command):
    result = run_distillery_cli(command, "--context", "Volume")
    assert result.returncode != 0
    assert "invalid choice" in (result.stderr + result.stdout).lower()


def settings_without_values(tmp_path):
    """A settings file with example-settings.ini's logging configuration and
    an empty [settings] section, so every required setting is missing."""
    example = (Path(__file__).parents[1] / "example-settings.ini").read_text()
    path = tmp_path / "settings.ini"
    path.write_text("[settings]\n\n" + example[example.index("[loggers]") :])
    return path


@pytest.mark.parametrize("workflow", ["preservation", "backup"])
def test_a_validation_failure_exits_without_a_traceback(tmp_path, workflow):
    settings = settings_without_values(tmp_path)
    cmd = [
        sys.executable,
        str(Path(__file__).parents[1] / "distillery.py"),
        "--settings",
        str(settings),
        workflow,
        "validate",
        "--context",
        "Nowhere",
    ]

    result = subprocess.run(cmd, capture_output=True, text=True, cwd=tmp_path)

    output = result.stdout + result.stderr
    assert result.returncode == 1
    assert "REQUIRED SETTINGS NOT SET" in output
    assert "Traceback" not in output
    assert "UNEXPECTED ERROR" not in output


def test_an_unexpected_error_still_shows_its_traceback(tmp_path):
    result = run_distillery_cli(
        "--settings", str(tmp_path / "missing.ini"), "backup", "validate", "--context", "Nowhere"
    )

    assert result.returncode == 1
    assert "Traceback" in result.stderr
    assert "Settings file not found" in result.stderr
