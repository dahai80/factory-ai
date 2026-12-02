import os
import subprocess
import sys
from pathlib import Path

# factory-ai launcher: execs the bundled Go daemon with install-friendly
# defaults. The wheel carries the platform binary next to this package; the
# sidecar interpreter is this venv's python (fusion-channel is a wheel
# dependency), so no workspace layout is required.


def bundled_binary() -> Path:
    base = Path(__file__).resolve().parent / "bin"
    for name in ("factory-ai", "factory-ai.exe"):
        p = base / name
        if p.is_file():
            return p
    raise SystemExit(
        "factory-ai: bundled daemon binary not found in %s — "
        "install a platform wheel (pip install fusion-factory-ai), not the sdist"
        % base
    )


def main() -> None:
    binary = bundled_binary()
    home = Path(os.environ.get("FUSION_FACTORY_AI_DIR", Path.home() / ".fusion" / "factory-ai"))
    env = dict(os.environ)
    # The daemon resolves the sidecar interpreter from this env first; point
    # it at the interpreter this package runs under (has fusion_channel).
    env.setdefault("FUSION_FACTORY_AI_SIDECAR_PYTHON", sys.executable)
    argv = [str(binary), "--dir", str(home)]
    argv += sys.argv[1:]
    (home / "logs").mkdir(parents=True, exist_ok=True)
    raise SystemExit(subprocess.call(argv, env=env))


if __name__ == "__main__":
    main()
