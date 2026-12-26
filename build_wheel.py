"""Build a Windows x64 wheel without changing the source checkout."""

import argparse
import hashlib
import shutil
import subprocess
import tempfile
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument("target", choices=["CP", "PRO"])
parser.add_argument("--sdk-dir", type=Path, default=ROOT / "sdk")
args = parser.parse_args()
target = args.target
filename, digest = {
    "CP": (
        "traderAPI_3.7.5_P2_CP_20260625.zip",
        "61de9c816f3a6852b395e02886d65acddfcdc1dd16d8b4512b21cb64f2f40745",
    ),
    "PRO": (
        "traderAPI_3.7.5_P2_20260806.zip",
        "74ab32bb5bf4736775f87118278a75d295fdacd6d657c175a274ebd90775c9a3",
    ),
}[target]
archive = args.sdk_dir / filename
if not archive.is_file() or hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
    parser.error(f"Missing SDK or SHA-256 mismatch: {archive}")

with tempfile.TemporaryDirectory() as tmp:
    stage = Path(tmp)
    for name in ("pyproject.toml", "README.md", "LICENSE"):
        shutil.copy(ROOT / name, stage)
    shutil.copytree(
        ROOT / "vnpy_sopt",
        stage / "vnpy_sopt",
        ignore=shutil.ignore_patterns(
            "*.pyd", "*.so", "__pycache__", "generator", "include", "libs"
        ),
    )
    api = stage / "vnpy_sopt/api"
    headers = api / "include/sopt"
    libs = api / "libs" / target
    headers.mkdir(parents=True)
    libs.mkdir(parents=True)
    with ZipFile(archive) as sdk:
        for member in sdk.namelist():
            path = Path(member)
            if path.parent.name.endswith("_traderapi64_windows_se"):
                if path.suffix in {".h", ".dll", ".lib"}:
                    dest = headers if path.suffix == ".h" else libs
                    (dest / path.name).write_bytes(sdk.read(member))
    meson = (ROOT / "meson.build").read_text()
    if meson.count("+pro'") != 1:
        raise ValueError("Expected one PRO version suffix")
    (stage / "meson.build").write_text(meson.replace("+pro'", f"+{target.lower()}'"))
    subprocess.run(
        ["uv", "build", "--wheel", "--python", "3.13", "--out-dir", ROOT / "dist", stage],
        check=True,
    )
