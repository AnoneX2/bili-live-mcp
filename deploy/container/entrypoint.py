# -*- coding: utf-8 -*-
"""Container entry point for Docker / VPS / PaaS deployments.

Auto-downloads and verifies X-ASR 1920ms ONNX files on first boot (Hugging Face by default
for overseas servers, optional ModelScope mirror), then starts the Streamable HTTP MCP server.
"""

from __future__ import annotations

import hashlib
import os
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

MODEL_DIR = ROOT / "data" / "models" / "xasr" / "chunk-1920ms-model"
MODEL_SOURCES = {
    "huggingface": (
        "https://huggingface.co/GilgameshWind/X-ASR-zh-en/resolve/main/"
        "deployment/models/chunk-1920ms-model"
    ),
    "modelscope": (
        "https://www.modelscope.cn/models/Gilgamesh-J/X-ASR-zh-en/resolve/master/"
        "deployment/models/chunk-1920ms-model"
    ),
}
MODEL_FILES = {
    "tokens.txt": (58806, "8ab5e8e441ec0c2028fa05b200ad1514d19b134e", "git-sha1"),
    "decoder-1920ms.onnx": (
        11309084,
        "3658368d274a5d5fd39a7ac20c46bed0ad9cfea1f0feddef30d5d89797c1f499",
        "sha256",
    ),
    "encoder-1920ms.onnx": (
        592958528,
        "4b631cb46ae8d9210e84887d71970bc149eddd49b7bc59a32dba57bc229c9bc5",
        "sha256",
    ),
    "joiner-1920ms.onnx": (
        10260467,
        "03781c98165a2385024c9cecdd2b6b13310d81db23a62c7da420782c2915cf81",
        "sha256",
    ),
}


def _digest(algorithm: str, size: int):
    value = hashlib.sha1() if algorithm == "git-sha1" else hashlib.sha256()
    if algorithm == "git-sha1":
        value.update(f"blob {size}".encode("ascii") + bytes([0]))
    return value


def _valid(path: Path, size: int, expected: str, algorithm: str) -> bool:
    if not path.is_file() or path.stat().st_size != size:
        return False
    digest = _digest(algorithm, size)
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest() == expected


def ensure_xasr_model() -> None:
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    pending = [
        name
        for name, (size, digest, algorithm) in MODEL_FILES.items()
        if not _valid(MODEL_DIR / name, size, digest, algorithm)
    ]
    if not pending:
        print(f"X-ASR 1920ms model verified at {MODEL_DIR}", file=sys.stderr, flush=True)
        return

    source = os.environ.get("XASR_DOWNLOAD_SOURCE", "huggingface").strip().lower()
    base_url = MODEL_SOURCES.get(source, MODEL_SOURCES["huggingface"])
    size_total = sum(MODEL_FILES[name][0] for name in pending)
    print(
        f"Downloading X-ASR 1920ms model ({size_total / 1024**2:.1f} MiB) from {source} -> {MODEL_DIR}",
        file=sys.stderr,
        flush=True,
    )
    for name in pending:
        size, expected, algorithm = MODEL_FILES[name]
        temp = MODEL_DIR / (name + ".download")
        digest = _digest(algorithm, size)
        received = 0
        url = f"{base_url}/{name}"
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "bili-live-mcp/0.1"})
            with urllib.request.urlopen(request, timeout=90) as response, temp.open("wb") as out:
                while True:
                    block = response.read(1024 * 1024)
                    if not block:
                        break
                    received += len(block)
                    if received > size:
                        raise RuntimeError(f"Unexpected oversized model file: {name}")
                    out.write(block)
                    digest.update(block)
                    if name.startswith("encoder-") and received % (64 * 1024 * 1024) < len(block):
                        print(
                            f"Downloaded {name}: {received / 1024**2:.0f} MiB",
                            file=sys.stderr,
                            flush=True,
                        )
                out.flush()
                os.fsync(out.fileno())
            if received != size or digest.hexdigest() != expected:
                raise RuntimeError(f"Model integrity check failed for {name}")
            os.replace(temp, MODEL_DIR / name)
            print(f"Verified {name}", file=sys.stderr, flush=True)
        except Exception:
            temp.unlink(missing_ok=True)
            raise


def main() -> int:
    auto_dl = os.environ.get("BILI_MCP_AUTO_DOWNLOAD_XASR", "1").strip().lower()
    if auto_dl not in {"0", "false", "no", "off"}:
        ensure_xasr_model()
    else:
        print("Skipping automatic X-ASR model download", file=sys.stderr, flush=True)

    from src.app import main as app_main

    return app_main(["serve"])


if __name__ == "__main__":
    sys.exit(main())
