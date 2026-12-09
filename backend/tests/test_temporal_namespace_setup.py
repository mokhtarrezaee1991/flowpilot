"""Exercise the actual namespace setup shell control flow without Docker."""

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
STUBS = """
seq() { echo 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; }
sleep() { :; }
describes=0
timeout() {
    case "$*" in
        *'cluster health') return 0 ;;
        *'namespace describe'*)
            describes=$((describes + 1))
            echo "describe $describes"
            [ "$mode" = existing ] ||
            { [ "$mode" = recover ] && [ "$describes" -eq 2 ]; } ||
            { [ "$mode" = confirm ] && [ "$describes" -eq 3 ]; }
            ;;
        *'namespace create'*) echo create; [ "$mode" = confirm ] ;;
        *) return 99 ;;
    esac
}
"""


@pytest.mark.parametrize(
    ("mode", "status", "lookups", "creations", "warnings"),
    [
        ("existing", 0, 1, 0, 0),
        ("recover", 0, 2, 1, 1),
        ("confirm", 0, 3, 1, 1),
        ("never", 1, 20, 20, 20),
    ],
)
def test_namespace_retry_flow(mode, status, lookups, creations, warnings):
    shell = shutil.which("sh")
    if shell is None:
        git_exec_path = subprocess.check_output(["git", "--exec-path"], text=True).strip()
        shell = str(Path(git_exec_path).parents[2] / "usr" / "bin" / "sh.exe")
    script = (ROOT / "infra/temporal/setup-namespace.sh").read_text(encoding="utf-8")
    run = subprocess.run(
        [shell, "-s"],
        input=f"mode={mode}\n{STUBS}\n{script}",
        text=True,
        capture_output=True,
        timeout=5,
        check=False,
    )
    assert run.returncode == status, run.stderr
    assert run.stdout.count("describe ") == lookups
    assert run.stdout.splitlines().count("create") == creations
    assert run.stderr.count("not confirmed (attempt") == warnings
