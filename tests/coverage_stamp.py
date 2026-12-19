"""Bind the successful AMD64 suite to its source and installed test providers."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

ROOTS = (".github", "containers", "doc", "include", "src", "tests")
FILES = (
    ".gitignore",
    "AGENTS.md",
    "COPYING",
    "Cargo.lock",
    "Cargo.toml",
    "Doxyfile",
    "Makefile",
    "QUALITY.md",
    "README.md",
    "build.rs",
    # Debian creates helper state before dh_auto_test; bind only source files.
    "debian/changelog",
    "debian/control",
    "debian/copyright",
    "debian/librptadvecholink-dev.install",
    "debian/librptadvecholink1.install",
    "debian/rules",
    "debian/source/format",
    "rptadv_echolink.pc.in",
    "rust-toolchain.toml",
)
PROVIDERS = (
    "librptadv_codec_gsm.so.1",
    "librptadv_codec_speex.so.1",
    "rpt_advanced/librptadv_jitter_adapter.so.1",
)


def sha(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def inputs(toolchain, native):
    paths = [Path(name) for name in FILES]
    paths.extend(
        path
        for root in ROOTS
        for path in Path(root).rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    )
    architecture = subprocess.check_output(
        ["dpkg", "--print-architecture"], text=True
    ).strip()
    if architecture != "amd64":
        raise ValueError("coverage evidence requires native Debian amd64")
    return {
        "source": digest([(str(path), sha(path)) for path in sorted(paths)]),
        "toolchain": subprocess.check_output(
            ["rustup", "run", toolchain, "rustc", "-vV"], text=True
        ),
        "image": os.environ.get("RPTADV_QUALITY_IMAGE", ""),
        "rustflags": os.environ.get("RUSTFLAGS", ""),
        "providers": {name: sha(native / name) for name in PROVIDERS},
    }


def main():
    mode, toolchain, report, native = sys.argv[1:5]
    report = Path(report)
    stamp = report.with_name("native-evidence.json")
    try:
        before = inputs(toolchain, Path(native))
        key = digest(before)
        if mode == "inputs":
            print(key)
            return
        evidence = {**before, "report": sha(report)}
        if mode == "record":
            if key != sys.argv[5]:
                raise ValueError("test inputs changed during the instrumented suite")
            pending = stamp.with_suffix(".tmp")
            pending.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
            pending.replace(stamp)
        elif mode == "verify":
            if json.loads(stamp.read_text(encoding="utf-8")) != evidence:
                raise ValueError("coverage source, report, or providers changed")
            print("Verified existing native AMD64 Rust test evidence.")
        else:
            raise ValueError(f"unknown evidence operation: {mode}")
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"{error}. Run make coverage-generate.") from error


if __name__ == "__main__":
    main()
