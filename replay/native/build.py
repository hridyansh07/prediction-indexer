"""Compile the native decoder and install it for the Python that runs this script.

    .venv/bin/python replay/native/build.py [--check]

`--check` only says whether this Python has the module, and which interface.
"""

import importlib.util
import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main(argv):
    target = Path(sysconfig.get_path("platlib")) / ("replay_cutfile" + sysconfig.get_config_var("EXT_SUFFIX"))
    if argv == ["--check"]:
        found = importlib.util.find_spec("replay_cutfile")
        print("not installed" if found is None else f"interface {__import__('replay_cutfile').API}: {found.origin}")
        return found is None
    environment = dict(os.environ, PYO3_PYTHON=sys.executable)
    if sys.platform == "darwin":   # the interpreter provides Python's symbols when it loads the module
        environment["RUSTFLAGS"] = "-C link-arg=-undefined -C link-arg=dynamic_lookup"
    subprocess.run(["cargo", "build", "--release", "--locked", "--features", "python"], cwd=HERE, env=environment, check=True)
    root = Path(os.environ.get("CARGO_TARGET_DIR", HERE / "target"))
    built = root / "release" / ("libreplay_cutfile" + (".dylib" if sys.platform == "darwin" else ".so"))
    fresh = target.with_name(target.name + ".new")
    shutil.copyfile(built, fresh)
    os.replace(fresh, target)   # running jobs keep the file they loaded
    print(target)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
