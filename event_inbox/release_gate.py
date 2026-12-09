"""SHA-256 release gate for sealing and verifying files before installation.

Every artifact is hashed before review; installation passes only when every file
on disk matches the reviewed manifest byte for byte and no expected file is missing.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class GateResult:
    passed: bool
    checked: int
    mismatches: tuple[str, ...]
    missing: tuple[str, ...]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def seal_manifest(root: Path, rel_paths: list[str]) -> dict[str, str]:
    """Build a sorted {relative_posix_path: sha256_hex} manifest for reviewed files."""
    manifest: dict[str, str] = {}
    for rel in sorted(rel_paths):
        norm = Path(rel).as_posix()
        full = root / norm
        if not full.is_file():
            raise FileNotFoundError(f"Cannot seal missing file: {norm}")
        manifest[norm] = sha256_file(full)
    return manifest


def verify_manifest(root: Path, manifest: dict[str, str]) -> GateResult:
    """Verify every file in manifest against the current bytes on disk."""
    missing: list[str] = []
    mismatches: list[str] = []
    for rel, expected_hash in sorted(manifest.items()):
        full = root / rel
        if not full.is_file():
            missing.append(rel)
            continue
        actual = sha256_file(full)
        if actual != expected_hash:
            mismatches.append(rel)
    passed = not missing and not mismatches
    return GateResult(
        passed=passed,
        checked=len(manifest),
        mismatches=tuple(mismatches),
        missing=tuple(missing),
    )
