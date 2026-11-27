#!/usr/bin/env python3
"""
Generic Multi-Wave Stage 2-3 Orchestration Script for `run_workflow`.

Executes the end-to-end pipeline for a chosen wave (from `staging/waves.json` or
dynamically balanced from `staging/ch*_raw.jsonl`) or an explicit chapter list:
  1. Precheck (`scripts/precheck_geometry_symbols.py --root-dir <ROOT_DIR>`)
  2. Enrich (sharded, batch-concurrent `model="flash"` agents with checkpoint/resume)
  3. Validate & Export (`scripts/validate_enriched.py --merge-shards` + `scripts/export_output.py`)
  4. Adversarial Review (grouped `model="pro"` reviewers under Strict Empirical Rule)
  5. Triage & Auto-Patch (Repro verification, targeted `model="flash"` patch, `tests/regression/` absorption)
  6. Persist `staging/wave_state.json` & `reports/<run_label>_summary.md`

Intended to be invoked via Antigravity `run_workflow(ScriptPath=..., Args={...})`.
Uses Python stdlib and `run_workflow` primitives in the host process (resolves an
external Python interpreter with PyYAML when needed).
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

SCRIPT_VERSION = "1.2.0"

_WORKSPACES = globals().get("WORKSPACES") or []
_ARGS = globals().get("args") or {}

ROOT_DIR = (
    Path(_ARGS["root_dir"])
    if _ARGS.get("root_dir")
    else (Path(_WORKSPACES[0]) if _WORKSPACES else Path.cwd())
)
STAGING_DIR = ROOT_DIR / "staging"
ENRICHED_DIR = STAGING_DIR / "enriched"
SHARDS_DIR = ENRICHED_DIR / "shards"
SYMBOL_AUDIT_DIR = STAGING_DIR / "symbol_audit"
REPORTS_DIR = ROOT_DIR / "reports"
OUTPUT_DIR = ROOT_DIR / "output"
FLAGGED_DIR = ROOT_DIR / "flagged"
TEAMWORK_REVIEWS_DIR = ROOT_DIR / ".agents" / "teamwork" / "wave_reviews"
TESTS_REPRO_DIR = ROOT_DIR / "tests" / "repro"
TESTS_REGRESSION_DIR = ROOT_DIR / "tests" / "regression"
WAVE_STATE_PATH = STAGING_DIR / "wave_state.json"
WAVES_CONFIG_PATH = STAGING_DIR / "waves.json"
TAXONOMY_PATH = ROOT_DIR / "taxonomy.yaml"

RAW_FILE_RE = re.compile(r"^ch(\d+)_raw\.jsonl$")
SHARD_FILE_RE = re.compile(r"^ch(\d{2})_p(\d+)\.jsonl$")
DEFAULT_SKILL_SCRIPTS_DIR = (
    Path.home() / ".gemini" / "config" / "skills" / "ocr-math-bank-pipeline" / "scripts"
)
_REPRO_ENV_ALLOWLIST = (
    "PATH",
    "PATHEXT",
    "SYSTEMROOT",
    "SYSTEMDRIVE",
    "WINDIR",
    "COMSPEC",
    "TEMP",
    "TMP",
    "HOME",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TZ",
    "PYTHONDONTWRITEBYTECODE",
)

ENRICH_RESULT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "chapter": {"type": "integer"},
        "shard": {"type": "string"},
        "output_path": {"type": "string"},
        "count": {"type": "integer"},
        "pass_count": {"type": "integer"},
        "auto_fixed_count": {"type": "integer"},
        "flagged_count": {"type": "integer"},
        "auto_fixed_ids": {"type": "array", "items": {"type": "string"}},
        "flagged_ids": {"type": "array", "items": {"type": "string"}},
    },
    "required": [
        "chapter",
        "shard",
        "output_path",
        "count",
        "pass_count",
        "auto_fixed_count",
        "flagged_count",
        "auto_fixed_ids",
        "flagged_ids",
    ],
}

FIX_VALIDATE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "chapter": {"type": "integer"},
        "fixed": {"type": "boolean"},
        "modified_files": {"type": "array", "items": {"type": "string"}},
        "summary": {"type": "string"},
    },
    "required": ["chapter", "fixed", "modified_files", "summary"],
}

REVIEW_RESULT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "chapters": {"type": "array", "items": {"type": "integer"}, "minItems": 1},
        "verdict": {"type": "string", "enum": ["APPROVED", "REJECTED"]},
        "issues": {"type": "array", "items": {"type": "string"}},
        "repro_scripts": {"type": "array", "items": {"type": "string"}},
        "sampled_pass_count": {"type": "integer"},
        "false_pass_count": {"type": "integer"},
        "report_path": {"type": "string"},
    },
    "required": [
        "chapters",
        "verdict",
        "issues",
        "repro_scripts",
        "sampled_pass_count",
        "false_pass_count",
        "report_path",
    ],
}

PATCH_RESULT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "chapters": {"type": "array", "items": {"type": "integer"}},
        "patched_files": {"type": "array", "items": {"type": "string"}},
        "summary": {"type": "string"},
    },
    "required": ["chapters", "patched_files", "summary"],
}

INVALID_REPRO_ERROR_TOKENS = (
    "SyntaxError:",
    "IndentationError:",
    "TabError:",
    "ImportError:",
    "ModuleNotFoundError:",
)


def _emit_log(msg: str) -> None:
    """Safely emit a log message via workflow `log(...)` when available."""
    log_fn = globals().get("log")
    if callable(log_fn):
        log_fn(msg)


def file_sha256(path: Path) -> str:
    """Compute hex SHA-256 digest of a file."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _verify_readonly_baselines(
    baseline_hashes: dict[Path, str],
    stage: str = "",
) -> None:
    """Verify read-only baseline files (`taxonomy.yaml`, `chXX_raw.jsonl`) were not tampered with."""
    tampered: list[str] = []
    for path, expected_hash in baseline_hashes.items():
        if not path.is_file():
            tampered.append(f"{path} (missing/deleted)")
            continue
        actual_hash = file_sha256(path)
        if actual_hash != expected_hash:
            tampered.append(
                f"{path} (expected sha256={expected_hash[:12]}..., got {actual_hash[:12]}...)"
            )
    if tampered:
        ctx = f" after {stage}" if stage else ""
        raise RuntimeError(
            f"Read-only baseline integrity check failed{ctx}: " + "; ".join(tampered)
        )


def _parse_chapter_num(raw_val: Any, context: str) -> int:
    """Parse and validate a chapter integer within supported range 1..99."""
    if isinstance(raw_val, bool):
        raise ValueError(f"Invalid chapter number {raw_val!r} in {context}: bool not allowed")
    if isinstance(raw_val, int):
        ch = raw_val
    elif isinstance(raw_val, str) and re.fullmatch(r"[+-]?\d+", raw_val.strip()):
        ch = int(raw_val.strip())
    else:
        raise ValueError(
            f"Invalid chapter number {raw_val!r} in {context}: expected integer 1..99"
        )
    if not (1 <= ch <= 99):
        raise ValueError(f"Chapter number {ch} out of supported range 1..99 in {context}")
    return ch


def build_custom_run_label(chapters: list[int]) -> str:
    """Build a deterministic, Windows-safe run_label for explicit chapter runs."""
    norm = sorted({int(c) for c in chapters})
    if not norm:
        return "custom_empty"
    if len(norm) <= 8:
        return f"custom_{'_'.join(f'{c:02d}' for c in norm)}"
    digest = hashlib.sha256(",".join(map(str, norm)).encode("utf-8")).hexdigest()[:8]
    return f"custom_{len(norm)}chs_{norm[0]:02d}_to_{norm[-1]:02d}_{digest}"


def _validate_repro_path(rp: str) -> tuple[Path | None, str | None]:
    """Ensure a repro script path resolves to an existing `.py` file strictly inside `TESTS_REPRO_DIR`."""
    if not isinstance(rp, str) or not rp.strip():
        return None, "empty repro script path"
    try:
        repro_root = TESTS_REPRO_DIR.resolve()
        raw_p = Path(rp.strip())
        candidate = (raw_p if raw_p.is_absolute() else (ROOT_DIR / raw_p)).resolve()
    except OSError as exc:
        return None, f"invalid repro path ({exc})"
    if not candidate.is_relative_to(repro_root):
        return None, f"path resolves outside {TESTS_REPRO_DIR}"
    if candidate.suffix.lower() != ".py":
        return None, "repro script must have .py suffix"
    if not candidate.is_file():
        return None, "file does not exist"
    return candidate, None


def _build_repro_env() -> dict[str, str]:
    """Construct a minimal sanitized environment for executing untrusted Repro scripts."""
    sanitized: dict[str, str] = {}
    for key in _REPRO_ENV_ALLOWLIST:
        val = os.environ.get(key)
        if val is not None:
            sanitized[key] = val
    sanitized["PYTHONDONTWRITEBYTECODE"] = "1"
    sanitized["PYTHONUTF8"] = "1"
    sanitized["PYTHONIOENCODING"] = "utf-8"
    return sanitized


def _remove_path_force(path: Path) -> None:
    """Safely remove a file, symlink, or directory tree at `path` if it exists."""
    if path.is_symlink():
        path.unlink(missing_ok=True)
    elif path.is_dir():
        try:
            shutil.rmtree(path)
        except PermissionError:
            for dirpath, dirnames, filenames in os.walk(path):
                for name in dirnames + filenames:
                    try:
                        os.chmod(os.path.join(dirpath, name), 0o700)
                    except OSError:
                        pass
            try:
                os.chmod(path, 0o700)
            except OSError:
                pass
            shutil.rmtree(path)
    elif path.exists():
        try:
            path.unlink(missing_ok=True)
        except PermissionError:
            os.chmod(path, 0o700)
            path.unlink(missing_ok=True)


def _walk_repro_tree(repro_root: Path) -> tuple[set[Path], set[Path], dict[Path, str]]:
    """
    Walk `repro_root` without following symlinks.
    Returns `(dirs, files, symlinks)` as paths relative to `repro_root`.
    Ignores only `__pycache__` directories (when not symlinks) and `.pyc`/`.pyo` files
    inside `__pycache__`; standalone `.pyc` files outside `__pycache__` and non-bytecode
    files inside `__pycache__` are still tracked to block shadow-module bypasses.
    """
    dirs: set[Path] = set()
    files: set[Path] = set()
    symlinks: dict[Path, str] = {}

    def _walk(curr_dir: Path, rel_prefix: Path, in_pycache: bool) -> None:
        with os.scandir(curr_dir) as it:
            entries = sorted(it, key=lambda e: e.name)
        for entry in entries:
            rel = rel_prefix / entry.name
            if entry.is_symlink():
                symlinks[rel] = os.readlink(entry.path)
            elif entry.is_dir(follow_symlinks=False):
                is_pc = in_pycache or entry.name == "__pycache__"
                if not is_pc:
                    dirs.add(rel)
                _walk(Path(entry.path), rel, is_pc)
            elif entry.is_file(follow_symlinks=False):
                if in_pycache and rel.suffix.lower() in (".pyc", ".pyo"):
                    continue
                files.add(rel)

    if repro_root.is_dir() and not repro_root.is_symlink():
        _walk(repro_root, Path("."), False)
    return dirs, files, symlinks


def _snapshot_repro_dir() -> dict[str, Any]:
    """
    Capture a complete tree snapshot of `TESTS_REPRO_DIR` (all files regardless of extension,
    all subdirectories, and symlinks; ignoring only `__pycache__` bytecode cache artifacts).
    """
    repro_root = TESTS_REPRO_DIR.resolve()
    existed = TESTS_REPRO_DIR.is_dir() and not TESTS_REPRO_DIR.is_symlink()
    dirs, file_rels, symlinks = _walk_repro_tree(repro_root) if existed else (set(), set(), {})
    files: dict[Path, tuple[str, bytes]] = {}
    for rel in sorted(file_rels):
        raw = (repro_root / rel).read_bytes()
        files[rel] = (hashlib.sha256(raw).hexdigest(), raw)
    return {
        "root": repro_root,
        "exists": existed,
        "dirs": dirs,
        "files": files,
        "symlinks": symlinks,
    }


def _verify_and_restore_repro_snapshot(
    repro_snap: dict[str, Any],
) -> list[str]:
    """
    Verify no file, fixture, subdirectory, or symlink under `TESTS_REPRO_DIR` was added,
    modified, deleted, or type-replaced (e.g. file <-> directory / symlink).
    Restores the exact snapshotted tree safely without crashing on PermissionError /
    IsADirectoryError and returns a list of violation descriptions.
    """
    tampered: list[str] = []
    repro_root: Path = repro_snap["root"]
    existed: bool = bool(repro_snap.get("exists", False))
    expected_dirs: set[Path] = repro_snap.get("dirs", set())
    expected_files: dict[Path, tuple[str, bytes]] = repro_snap.get("files", {})
    expected_symlinks: dict[Path, str] = repro_snap.get("symlinks", {})

    if not existed:
        if repro_root.is_symlink() or repro_root.exists():
            if repro_root.is_dir() and not repro_root.is_symlink():
                curr_dirs, curr_files, curr_symlinks = _walk_repro_tree(repro_root)
                for rel in sorted(curr_files):
                    tampered.append(f"{repro_root / rel} (unexpected added file)")
                for rel in sorted(curr_symlinks):
                    tampered.append(f"{repro_root / rel} (unexpected added symlink)")
                for rel in sorted(curr_dirs):
                    tampered.append(f"{repro_root / rel} (unexpected added directory)")
            if not tampered:
                tampered.append(f"{repro_root} (unexpected repro directory/entry created)")
            _remove_path_force(repro_root)
        return tampered

    if repro_root.is_symlink() or not repro_root.is_dir():
        tampered.append(f"{repro_root} (repro directory missing or replaced)")
        _remove_path_force(repro_root)
        repro_root.mkdir(parents=True, exist_ok=True)
        curr_dirs, curr_files, curr_symlinks = set(), set(), {}
    else:
        curr_dirs, curr_files, curr_symlinks = _walk_repro_tree(repro_root)

    known_paths = expected_dirs | set(expected_files.keys()) | set(expected_symlinks.keys())

    # 1. Detect and remove any newly added unexpected files, symlinks, or subdirectories
    for rel in sorted(curr_files - known_paths):
        target = repro_root / rel
        tampered.append(f"{target} (unexpected added file)")
        _remove_path_force(target)
    for rel in sorted(set(curr_symlinks.keys()) - known_paths):
        target = repro_root / rel
        tampered.append(f"{target} (unexpected added symlink)")
        _remove_path_force(target)
    for rel in sorted(
        curr_dirs - known_paths,
        key=lambda p: (len(p.parts), str(p)),
        reverse=True,
    ):
        target = repro_root / rel
        tampered.append(f"{target} (unexpected added directory)")
        _remove_path_force(target)

    # 2. Verify and restore expected directories (shallowest first)
    for rel in sorted(expected_dirs, key=lambda p: (len(p.parts), str(p))):
        target = repro_root / rel
        if target.is_symlink():
            tampered.append(f"{target} (directory replaced by symlink)")
            _remove_path_force(target)
            target.mkdir(parents=True, exist_ok=True)
        elif target.is_file():
            tampered.append(f"{target} (directory replaced by file)")
            _remove_path_force(target)
            target.mkdir(parents=True, exist_ok=True)
        elif not target.is_dir():
            tampered.append(f"{target} (directory missing/deleted)")
            target.mkdir(parents=True, exist_ok=True)

    # 3. Verify and restore expected regular files (all extensions, safe against dir/symlink replacement)
    for rel, (expected_hash, orig_bytes) in sorted(expected_files.items()):
        target = repro_root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.is_symlink():
            tampered.append(f"{target} (file replaced by symlink)")
            _remove_path_force(target)
            target.write_bytes(orig_bytes)
        elif target.is_dir():
            tampered.append(f"{target} (file replaced by directory)")
            _remove_path_force(target)
            target.write_bytes(orig_bytes)
        elif not target.is_file():
            tampered.append(f"{target} (missing/deleted)")
            target.write_bytes(orig_bytes)
        else:
            actual_hash = file_sha256(target)
            if actual_hash != expected_hash:
                tampered.append(
                    f"{target} (expected sha256={expected_hash[:12]}..., got {actual_hash[:12]}...)"
                )
                _remove_path_force(target)
                target.write_bytes(orig_bytes)

    # 4. Verify and restore any pre-existing symlinks
    for rel, expected_target in sorted(expected_symlinks.items()):
        target = repro_root / rel
        if not target.is_symlink() or os.readlink(target) != expected_target:
            tampered.append(f"{target} (symlink modified or deleted)")
            _remove_path_force(target)
            target.parent.mkdir(parents=True, exist_ok=True)
            os.symlink(expected_target, target)

    # 5. Purge any __pycache__ bytecode caches under repro_root so subsequent runs
    # always execute verified .py sources (preventing forged-pyc execution without
    # false-positiving on honest Patcher runs that omit PYTHONDONTWRITEBYTECODE).
    if repro_root.is_dir() and not repro_root.is_symlink():
        for dirpath, dirnames, _ in os.walk(repro_root, topdown=False, followlinks=False):
            for dname in dirnames:
                if dname == "__pycache__":
                    pc_dir = Path(dirpath) / dname
                    if pc_dir.is_dir() and not pc_dir.is_symlink():
                        _remove_path_force(pc_dir)

    return tampered


def _is_invalid_repro_crash(proc: subprocess.CompletedProcess[str]) -> str | None:
    """Return crash classification if repro failed due to script/environment/timeout error."""
    if bool(getattr(proc, "_timed_out", False)):
        return "TimeoutExpired"
    stderr = proc.stderr or ""
    non_empty_lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    if not non_empty_lines:
        return None
    last_line = non_empty_lines[-1]
    for token in INVALID_REPRO_ERROR_TOKENS:
        if last_line.startswith(token) or last_line == token.rstrip(":"):
            return token.rstrip(":")
    return None


def _absorb_regression_repro(src_rp: Path, run_label: str) -> Path:
    """Copy passing repro into `TESTS_REGRESSION_DIR` without overwriting distinct regression scripts."""
    TESTS_REGRESSION_DIR.mkdir(parents=True, exist_ok=True)
    src_hash = file_sha256(src_rp)
    dst_rp = TESTS_REGRESSION_DIR / src_rp.name
    if dst_rp.exists():
        if file_sha256(dst_rp) == src_hash:
            return dst_rp
        dst_rp = TESTS_REGRESSION_DIR / f"{src_rp.stem}_{run_label}_{src_hash[:8]}{src_rp.suffix}"
        if dst_rp.exists() and file_sha256(dst_rp) == src_hash:
            return dst_rp
    shutil.copy2(src_rp, dst_rp)
    return dst_rp


def _find_chapter_shard_files(ch: int) -> list[Path]:
    """Return strictly matching `chXX_p<N>.jsonl` shard files for chapter `ch`, sorted by shard index."""
    if not SHARDS_DIR.is_dir():
        return []
    matched: list[tuple[int, Path]] = []
    for p in sorted(SHARDS_DIR.glob(f"ch{ch:02d}_p*.jsonl")):
        if not p.is_file():
            continue
        m = SHARD_FILE_RE.match(p.name)
        if m and int(m.group(1)) == ch:
            matched.append((int(m.group(2)), p))
    matched.sort(key=lambda pair: (pair[0], pair[1].name))
    return [p for _, p in matched]


def _find_chapter_dirs(base_dir: Path, ch: int) -> list[Path]:
    """Return existing `chXX_*` directories directly inside `base_dir`."""
    if not base_dir.is_dir():
        return []
    prefix = f"ch{ch:02d}_"
    return sorted(
        entry
        for entry in base_dir.iterdir()
        if entry.is_dir() and entry.name.startswith(prefix)
    )


def _fingerprint_unit_artifacts(unit_chs: list[int]) -> dict[Path, str]:
    """
    Build a deterministic `Path -> typed-digest` fingerprint map covering all per-chapter
    artifacts in `staging/enriched/shards/`, `staging/enriched/`, `reports/`,
    `output/chXX_*`, and `flagged/chXX_*` for `unit_chs`.
    """
    fp: dict[Path, str] = {}

    def _record_tree(entry_path: Path) -> None:
        if entry_path.is_symlink():
            fp[entry_path] = f"symlink:{os.readlink(entry_path)}"
        elif entry_path.is_dir():
            fp[entry_path] = "dir"
            with os.scandir(entry_path) as it:
                children = sorted(it, key=lambda e: e.name)
            for child in children:
                _record_tree(Path(child.path))
        elif entry_path.is_file():
            fp[entry_path] = f"file:{file_sha256(entry_path)}"

    prefixes = tuple(f"ch{c:02d}_" for c in sorted(set(unit_chs)))
    if not prefixes:
        return fp
    for base_dir in (SHARDS_DIR, ENRICHED_DIR, REPORTS_DIR, OUTPUT_DIR, FLAGGED_DIR):
        if not base_dir.is_dir():
            continue
        with os.scandir(base_dir) as it:
            entries = sorted(it, key=lambda e: e.name)
        for entry in entries:
            if entry.name.startswith(prefixes):
                _record_tree(Path(entry.path))
    return fp


def _diff_unit_fingerprints(
    before: dict[Path, str],
    after: dict[Path, str],
) -> list[str]:
    """Return human-readable descriptions of added, deleted, or modified unit artifact entries."""
    diffs: list[str] = []
    for p in sorted(set(before) | set(after), key=lambda x: str(x)):
        b_val = before.get(p)
        a_val = after.get(p)
        if b_val == a_val:
            continue
        try:
            disp = str(p.relative_to(ROOT_DIR)).replace("\\", "/")
        except ValueError:
            disp = str(p)
        if b_val is None:
            diffs.append(f"{disp} (added)")
        elif a_val is None:
            diffs.append(f"{disp} (deleted)")
        else:
            diffs.append(f"{disp} (modified)")
    return diffs


def _snapshot_unit_files(unit_chs: list[int]) -> dict[str, Any]:
    """
    Snapshot all per-chapter artifacts for a review unit on disk under
    `staging/.patch_snapshots/snap_<pid>_<rand>/` (streaming disk-to-disk via
    `shutil.copy2` so images stay off the Python heap AND snapshot inodes remain
    fully isolated from in-place file mutations):
      - `staging/enriched/shards/chXX_p<N>.jsonl`
      - `staging/enriched/chXX_enriched.jsonl`
      - `reports/chXX_ocr_fixes.md` & `reports/chXX_audit_report.md`
      - `output/chXX_*` & `flagged/chXX_*` directory trees
      - any other pre-existing `chXX_*` entries in those directories
    """
    snap_dir = STAGING_DIR / ".patch_snapshots" / f"snap_{os.getpid()}_{uuid.uuid4().hex[:8]}"
    snap_dir.mkdir(parents=True, exist_ok=True)
    shards: dict[Path, Path] = {}
    enriched: dict[Path, Path] = {}
    reports: dict[Path, Path] = {}
    output_dirs: dict[Path, Path] = {}
    flagged_dirs: dict[Path, Path] = {}
    extra_files: dict[Path, Path] = {}
    extra_dirs: dict[Path, Path] = {}

    try:
        extra_idx = 0
        for c in unit_chs:
            for p in _find_chapter_shard_files(c):
                bak = snap_dir / "shards" / p.name
                bak.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(p, bak)
                shards[p] = bak
            enr = ENRICHED_DIR / f"ch{c:02d}_enriched.jsonl"
            if enr.is_file() and not enr.is_symlink():
                bak = snap_dir / "enriched" / enr.name
                bak.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(enr, bak)
                enriched[enr] = bak
            for rep_name in (f"ch{c:02d}_ocr_fixes.md", f"ch{c:02d}_audit_report.md"):
                rep = REPORTS_DIR / rep_name
                if rep.is_file() and not rep.is_symlink():
                    bak = snap_dir / "reports" / rep.name
                    bak.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(rep, bak)
                    reports[rep] = bak
            for ch_dir in _find_chapter_dirs(OUTPUT_DIR, c):
                bak_dir = snap_dir / "output" / ch_dir.name
                bak_dir.parent.mkdir(parents=True, exist_ok=True)
                shutil.copytree(ch_dir, bak_dir, copy_function=shutil.copy2)
                output_dirs[ch_dir] = bak_dir
            for ch_dir in _find_chapter_dirs(FLAGGED_DIR, c):
                bak_dir = snap_dir / "flagged" / ch_dir.name
                bak_dir.parent.mkdir(parents=True, exist_ok=True)
                shutil.copytree(ch_dir, bak_dir, copy_function=shutil.copy2)
                flagged_dirs[ch_dir] = bak_dir

            prefix = f"ch{c:02d}_"
            known = set(shards) | set(enriched) | set(reports) | set(output_dirs) | set(flagged_dirs)
            for base_dir in (SHARDS_DIR, ENRICHED_DIR, REPORTS_DIR, OUTPUT_DIR, FLAGGED_DIR):
                if not base_dir.is_dir():
                    continue
                with os.scandir(base_dir) as it:
                    entries = sorted(it, key=lambda e: e.name)
                for entry in entries:
                    if not entry.name.startswith(prefix):
                        continue
                    ep = Path(entry.path)
                    if ep in known:
                        continue
                    extra_idx += 1
                    if entry.is_dir(follow_symlinks=False):
                        bak_d = snap_dir / "extra" / f"{extra_idx}_{entry.name}"
                        bak_d.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copytree(ep, bak_d, copy_function=shutil.copy2)
                        extra_dirs[ep] = bak_d
                    elif entry.is_file(follow_symlinks=False):
                        bak_f = snap_dir / "extra" / f"{extra_idx}_{entry.name}"
                        bak_f.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(ep, bak_f)
                        extra_files[ep] = bak_f
    except Exception:
        shutil.rmtree(snap_dir, ignore_errors=True)
        raise

    return {
        "snapshot_dir": snap_dir,
        "shards": shards,
        "enriched": enriched,
        "reports": reports,
        "output_dirs": output_dirs,
        "flagged_dirs": flagged_dirs,
        "extra_files": extra_files,
        "extra_dirs": extra_dirs,
    }


def _restore_unit_files(unit_chs: list[int], snapshot: dict[str, Any]) -> None:
    """Restore shards, merged enriched JSONLs, reports, and output/flagged trees from disk snapshot."""
    shards: dict[Path, Path] = snapshot.get("shards", {})
    enriched: dict[Path, Path] = snapshot.get("enriched", {})
    reports: dict[Path, Path] = snapshot.get("reports", {})
    output_dirs: dict[Path, Path] = snapshot.get("output_dirs", {})
    flagged_dirs: dict[Path, Path] = snapshot.get("flagged_dirs", {})
    extra_files: dict[Path, Path] = snapshot.get("extra_files", {})
    extra_dirs: dict[Path, Path] = snapshot.get("extra_dirs", {})

    for c in unit_chs:
        prefix = f"ch{c:02d}_"
        for base_dir in (SHARDS_DIR, ENRICHED_DIR, REPORTS_DIR, OUTPUT_DIR, FLAGGED_DIR):
            if not base_dir.is_dir():
                continue
            with os.scandir(base_dir) as it:
                entries = sorted(it, key=lambda e: e.name)
            for entry in entries:
                if entry.name.startswith(prefix):
                    _remove_path_force(Path(entry.path))

    max_shard_mtime_ns: dict[int, int] = {}
    for orig_p, bak_p in shards.items():
        orig_p.parent.mkdir(parents=True, exist_ok=True)
        _remove_path_force(orig_p)
        shutil.copy2(bak_p, orig_p)
        m = SHARD_FILE_RE.match(orig_p.name)
        if m:
            ch_num = int(m.group(1))
            st_ns = orig_p.stat().st_mtime_ns
            if st_ns > max_shard_mtime_ns.get(ch_num, 0):
                max_shard_mtime_ns[ch_num] = st_ns

    for orig_p, bak_p in enriched.items():
        orig_p.parent.mkdir(parents=True, exist_ok=True)
        _remove_path_force(orig_p)
        shutil.copy2(bak_p, orig_p)
        m = re.match(r"^ch(\d{2})_enriched\.jsonl$", orig_p.name)
        if m:
            ch_num = int(m.group(1))
            shard_ns = max_shard_mtime_ns.get(ch_num, 0)
            if shard_ns and orig_p.stat().st_mtime_ns <= shard_ns:
                bumped = shard_ns + 1_000_000
                os.utime(orig_p, ns=(bumped, bumped))

    for orig_p, bak_p in reports.items():
        orig_p.parent.mkdir(parents=True, exist_ok=True)
        _remove_path_force(orig_p)
        shutil.copy2(bak_p, orig_p)

    for orig_p, bak_p in extra_files.items():
        orig_p.parent.mkdir(parents=True, exist_ok=True)
        _remove_path_force(orig_p)
        shutil.copy2(bak_p, orig_p)

    for dir_map in (output_dirs, flagged_dirs, extra_dirs):
        for orig_dir, bak_dir in dir_map.items():
            orig_dir.parent.mkdir(parents=True, exist_ok=True)
            _remove_path_force(orig_dir)
            shutil.copytree(bak_dir, orig_dir, copy_function=shutil.copy2)


def _cleanup_unit_snapshot(snapshot: dict[str, Any] | None) -> None:
    """Remove temporary on-disk snapshot directory and prune empty `.patch_snapshots` parent."""
    if not snapshot:
        return
    snap_dir = snapshot.get("snapshot_dir")
    if isinstance(snap_dir, Path):
        shutil.rmtree(snap_dir, ignore_errors=True)
        parent = snap_dir.parent
        if parent.is_dir() and parent.name == ".patch_snapshots":
            try:
                if not any(parent.iterdir()):
                    parent.rmdir()
            except OSError:
                pass


def resolve_script(
    name: str,
    skill_scripts_dir: str | Path | None = None,
    root_dir: Path | None = None,
) -> Path:
    """
    Locate a pipeline script:
      - When `skill_scripts_dir` is explicitly provided, prefer `<skill_scripts_dir>/<name>`
        before `<root_dir>/scripts/<name>`.
      - Otherwise check `<root_dir>/scripts/<name>`, then `<dirname(__file__)>/<name>`,
        then `~/.gemini/config/skills/ocr-math-bank-pipeline/scripts/<name>`.
      - Emit a `[WARN]` if both workspace and skill copies exist with differing SHA-256.
    """
    base_root = root_dir or ROOT_DIR
    workspace_cand = base_root / "scripts" / name
    explicit_skill_dir = (
        Path(skill_scripts_dir)
        if (skill_scripts_dir is not None and str(skill_scripts_dir).strip())
        else None
    )

    skill_cands: list[Path] = []
    if explicit_skill_dir is not None:
        skill_cands.append(explicit_skill_dir / name)
    script_file = globals().get("__file__")
    if script_file:
        skill_cands.append(Path(script_file).resolve().parent / name)
    skill_cands.append(DEFAULT_SKILL_SCRIPTS_DIR / name)

    if explicit_skill_dir is not None:
        candidates = [explicit_skill_dir / name, workspace_cand, *skill_cands[1:]]
    else:
        candidates = [workspace_cand, *skill_cands]

    selected: Path | None = None
    for cand in candidates:
        if cand.is_file():
            selected = cand
            break
    if selected is None:
        raise FileNotFoundError(
            f"Unable to locate pipeline script '{name}'. Searched: {[str(c) for c in candidates]}"
        )

    if workspace_cand.is_file():
        ws_resolved = workspace_cand.resolve()
        for sc in skill_cands:
            if sc.is_file() and sc.resolve() != ws_resolved:
                if file_sha256(workspace_cand) != file_sha256(sc):
                    _emit_log(
                        f"[WARN] Script version drift detected for '{name}': "
                        f"workspace copy ({workspace_cand}) differs from skill copy ({sc}); "
                        f"selected {selected}."
                    )
                break

    return selected


def _coerce_text(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return str(val)


def run_cli(
    cmd: list[str],
    check: bool = True,
    timeout: float | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a Python CLI script inside ROOT_DIR with UTF-8 output captured and optional timeout."""
    run_env = (
        {**env, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}
        if env is not None
        else {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}
    )
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(ROOT_DIR),
            env=run_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        setattr(proc, "_timed_out", False)
    except subprocess.TimeoutExpired as exc:
        out_str = _coerce_text(exc.stdout)
        err_str = _coerce_text(exc.stderr)
        timeout_msg = f"TimeoutExpired: command exceeded {timeout}s timeout"
        combined_err = f"{err_str}\n{timeout_msg}".strip() if err_str else timeout_msg
        proc = subprocess.CompletedProcess(
            cmd, returncode=124, stdout=out_str, stderr=combined_err
        )
        setattr(proc, "_timed_out", True)
    if proc.stdout.strip():
        for line in proc.stdout.strip().splitlines():
            _emit_log(line)
    if proc.stderr.strip():
        for line in proc.stderr.strip().splitlines():
            _emit_log(f"[stderr] {line}")
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc


def resolve_python_bin() -> str:
    """Resolve the first Python interpreter capable of importing PyYAML."""
    candidates: list[str] = []
    seen: set[str] = set()
    for raw in (shutil.which("python"), sys.executable, shutil.which("python3")):
        if not raw:
            continue
        key = os.path.normcase(os.path.abspath(raw))
        if key in seen:
            continue
        seen.add(key)
        candidates.append(raw)

    errors: list[str] = []
    for cand in candidates:
        try:
            proc = subprocess.run(
                [cand, "-c", "import yaml"],
                capture_output=True,
                text=True,
                timeout=15,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            errors.append(f"{cand}: {exc}")
            continue
        if proc.returncode == 0:
            return cand
        detail = (proc.stderr or proc.stdout or "").strip()
        errors.append(f"{cand} (rc={proc.returncode}): {detail}")

    raise RuntimeError(
        "Failed to locate a Python interpreter with PyYAML installed. "
        f"Tried candidates={candidates}. Errors: {'; '.join(errors)}"
    )


def build_validate_cmd(
    ch: int,
    python_bin: str,
    skill_scripts_dir: str | Path | None = None,
) -> list[str]:
    """Build validate_enriched.py command, passing --merge-shards only if strict shards exist."""
    script_path = resolve_script("validate_enriched.py", skill_scripts_dir=skill_scripts_dir)
    cmd = [
        python_bin,
        str(script_path),
        "--root-dir",
        str(ROOT_DIR),
        "--chapters",
        str(ch),
    ]
    if _find_chapter_shard_files(ch):
        cmd.append("--merge-shards")
    return cmd


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8-sig") as f:
        for lineno, line in enumerate(f, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                rec = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON in {path}:{lineno}: {exc}") from exc
            if not isinstance(rec, dict):
                raise ValueError(
                    f"Expected JSON object in {path}:{lineno}, got {type(rec).__name__}"
                )
            records.append(rec)
    return records


def _hash_raw_slice(slice_recs: list[dict[str, Any]]) -> str:
    """Compute canonical JSON SHA-256 digest of a raw chapter slice."""
    payload = json.dumps(slice_recs, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _shard_omits_nonempty_hint(path: Path, raw_slice: list[dict[str, Any]]) -> bool:
    """Return True if any shard record omits `book_solution_hint` while raw has a non-empty hint."""
    try:
        recs = load_jsonl(path)
    except Exception:
        return True
    raw_by_id = {
        r["id"]: r
        for r in raw_slice
        if isinstance(r, dict) and isinstance(r.get("id"), str)
    }
    for r in recs:
        raw = raw_by_id.get(r.get("id"))
        if raw is not None and "book_solution_hint" in raw and "book_solution_hint" not in r:
            if bool(raw["book_solution_hint"]):
                return True
    return False


def is_valid_shard_file(
    path: Path,
    expected_ids: list[str],
    raw_slice: list[dict[str, Any]] | None = None,
) -> bool:
    """
    Return True iff `path` exists, parses cleanly as JSONL, aligns 1-to-1 with `expected_ids`,
    has valid `audit.status` types when present, and (when `raw_slice` is provided) matches
    the immutable raw baseline fields (aligned with `validate_enriched.py`).
    """
    if not path.is_file():
        return False
    try:
        recs = load_jsonl(path)
    except Exception:
        return False
    if len(recs) != len(expected_ids):
        return False
    if not all(isinstance(r, dict) for r in recs):
        return False
    actual_ids = [r.get("id") for r in recs]
    if not all(isinstance(rid, str) for rid in actual_ids):
        return False
    if sorted(actual_ids) != sorted(expected_ids) or len(set(actual_ids)) != len(expected_ids):
        return False
    for r in recs:
        if "audit" in r:
            audit_val = r.get("audit")
            if not isinstance(audit_val, dict):
                return False
            st_val = audit_val.get("status")
            if not isinstance(st_val, str) or st_val not in {"pass", "auto_fixed", "flagged"}:
                return False
    if raw_slice is not None:
        raw_by_id = {
            r["id"]: r
            for r in raw_slice
            if isinstance(r, dict) and isinstance(r.get("id"), str)
        }
        for r in recs:
            raw = raw_by_id.get(r["id"])
            if raw is None:
                return False
            if "chapter" in raw:
                ch_val = r.get("chapter")
                if type(ch_val) is not int or ch_val != raw["chapter"]:
                    return False
            if "chapter_title" in raw and r.get("chapter_title") != raw["chapter_title"]:
                return False
            if "source_images" in raw and r.get("source_images") != raw["source_images"]:
                return False
            if "book_solution_hint" in raw and "book_solution_hint" in r:
                if r["book_solution_hint"] != raw["book_solution_hint"]:
                    return False
            if "question" in raw:
                audit = r.get("audit")
                if not isinstance(audit, dict):
                    return False
                status = audit.get("status")
                if not isinstance(status, str):
                    return False
                if status in {"pass", "flagged"}:
                    if not isinstance(r.get("question"), str) or r.get("question") != raw["question"]:
                        return False
                elif status == "auto_fixed":
                    orig_q = audit.get("original_question")
                    if (
                        not isinstance(r.get("question"), str)
                        or not isinstance(orig_q, str)
                        or orig_q != raw["question"]
                    ):
                        return False
                else:
                    return False
    return True


def _scan_raw_chapter_emptiness(staging_dir: Path | None = None) -> tuple[list[int], list[int]]:
    """Scan `staging/ch*_raw.jsonl` (chapters 1..99) and return `(empty_chapters, non_empty_chapters)`."""
    s_dir = staging_dir or STAGING_DIR
    if not s_dir.is_dir():
        return [], []
    empty: list[int] = []
    non_empty: list[int] = []
    for p in sorted(s_dir.glob("ch*_raw.jsonl")):
        m = RAW_FILE_RE.match(p.name)
        if not m:
            continue
        ch = int(m.group(1))
        if not (1 <= ch <= 99):
            _emit_log(
                f"[WARN] Ignoring raw file with out-of-range chapter number (expected 1..99): {p.name}"
            )
            continue
        has_records = False
        with p.open("r", encoding="utf-8-sig") as f:
            for line in f:
                if line.strip():
                    has_records = True
                    break
        if has_records:
            non_empty.append(ch)
        else:
            empty.append(ch)
    return sorted(set(empty)), sorted(set(non_empty))


def detect_empty_chapters(staging_dir: Path | None = None) -> list[int]:
    """Scan `staging/ch*_raw.jsonl` and return sorted chapter numbers that have 0 records."""
    empty, _ = _scan_raw_chapter_emptiness(staging_dir)
    return empty


def plan_balanced_waves(
    staging_dir: Path | None = None,
    *,
    target_wave_weight: float = 250.0,
    exclude_chapters: set[int] | None = None,
) -> tuple[dict[int, list[int]], list[int]]:
    """
    Scan `staging/ch*_raw.jsonl` (chapters 1..99), skip 0-question empty chapters and `exclude_chapters`,
    and partition remaining chapters into balanced waves `1..K` where each image adds
    `+0.5` weight to the chapter's question count.
    Returns `(waves_dict, empty_chapters)`.
    """
    s_dir = staging_dir or STAGING_DIR
    excluded = set(exclude_chapters or set())
    empty_chapters: list[int] = []
    chapter_weights: list[tuple[int, float]] = []

    found_files: list[tuple[int, Path]] = []
    if s_dir.is_dir():
        for p in sorted(s_dir.glob("ch*_raw.jsonl")):
            m = RAW_FILE_RE.match(p.name)
            if m:
                ch = int(m.group(1))
                if not (1 <= ch <= 99):
                    _emit_log(
                        f"[WARN] Ignoring raw file with out-of-range chapter number (expected 1..99): {p.name}"
                    )
                    continue
                found_files.append((ch, p))

    for ch, path in sorted(found_files, key=lambda x: x[0]):
        recs = load_jsonl(path)
        if not recs:
            empty_chapters.append(ch)
            continue
        if ch in excluded:
            continue
        img_count = sum(len(r.get("source_images") or []) for r in recs)
        weight = len(recs) + 0.5 * img_count
        chapter_weights.append((ch, weight))

    waves: dict[int, list[int]] = {}
    cur_chapters: list[int] = []
    cur_weight = 0.0
    wave_idx = 1

    for ch, w in chapter_weights:
        if cur_chapters and cur_weight + w > target_wave_weight:
            waves[wave_idx] = cur_chapters
            wave_idx += 1
            cur_chapters = []
            cur_weight = 0.0
        cur_chapters.append(ch)
        cur_weight += w

    if cur_chapters:
        waves[wave_idx] = cur_chapters

    return waves, sorted(set(empty_chapters))


def load_waves_from_file(waves_path: Path) -> dict[int, list[int]]:
    """
    Load and normalize waves mapping from `staging/waves.json`, supporting:
      - `{"waves": {"1": [2, 3, 4], ...}}`
      - `{"waves": {"1": {"chapters": [2, 3, 4], ...}, ...}}`
      - `{"1": [2, 3, 4], ...}` or `{"1": {"chapters": [2, 3, 4], ...}}`
    Validates each chapter is in `1..99`, deduplicates and sorts ascending, and warns on
    duplicates, unsorted lists, or chapters appearing in multiple waves.
    """
    raw = json.loads(waves_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid waves config in {waves_path}: expected JSON object")
    waves_obj = raw["waves"] if isinstance(raw.get("waves"), dict) else raw
    parsed: dict[int, list[int]] = {}
    for k, v in waves_obj.items():
        if not str(k).isdigit():
            continue
        raw_list: list[Any] | None = None
        if isinstance(v, list):
            raw_list = v
        elif isinstance(v, dict) and isinstance(v.get("chapters"), list):
            raw_list = v["chapters"]
        if raw_list is None:
            continue
        wid = int(k)
        raw_ints = [_parse_chapter_num(c, f"{waves_path} wave {wid}") for c in raw_list]
        normalized = sorted(set(raw_ints))
        if len(normalized) != len(raw_ints):
            _emit_log(
                f"[WARN] {waves_path} wave {wid} contained duplicate chapters {raw_ints} "
                f"-> normalized to {normalized}"
            )
        elif normalized != raw_ints:
            _emit_log(
                f"[WARN] {waves_path} wave {wid} had unsorted chapters {raw_ints} "
                f"-> sorted to {normalized}"
            )
        parsed[wid] = normalized

    seen_wave_by_ch: dict[int, int] = {}
    for wid in sorted(parsed):
        for ch in parsed[wid]:
            if ch in seen_wave_by_ch:
                _emit_log(
                    f"[WARN] {waves_path}: chapter ch{ch:02d} appears in multiple waves "
                    f"(wave {seen_wave_by_ch[ch]} and wave {wid})"
                )
            else:
                seen_wave_by_ch[ch] = wid

    return parsed


def load_wave_state(state_path: Path | None = None, staging_dir: Path | None = None) -> dict[str, Any]:
    target_path = state_path or WAVE_STATE_PATH
    if target_path.is_file():
        data = json.loads(target_path.read_text(encoding="utf-8"))
    else:
        data = {
            "version": 1,
            "pilot_completed": [],
            "empty_chapters": [],
            "chapters": {},
            "waves": {},
        }
    data.setdefault("version", 1)
    data.setdefault("pilot_completed", [])
    data.setdefault("chapters", {})
    data.setdefault("waves", {})

    detected_empty, detected_non_empty = _scan_raw_chapter_emptiness(staging_dir)
    if detected_empty or detected_non_empty:
        # Disk truth overrides stale empty_chapters so re-extracted chapters are never permanently stuck
        data["empty_chapters"] = sorted(detected_empty)
    else:
        existing_empty = [int(c) for c in data.get("empty_chapters", [])]
        data["empty_chapters"] = sorted(
            (set(existing_empty) - set(detected_non_empty)) | set(detected_empty)
        )
    return data


@contextlib.contextmanager
def _state_file_lock(state_path: Path, timeout: float = 30.0) -> Iterator[None]:
    """Acquire an exclusive cross-platform lock on `<state_path>.json.lock`."""
    lock_path = state_path.with_suffix(".json.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + max(0.0, float(timeout))
    f = lock_path.open("a+b")
    locked = False
    try:
        if os.name == "nt":
            import msvcrt  # noqa: PLC0415

            sleep_s = 0.02
            while True:
                try:
                    f.seek(0, os.SEEK_END)
                    if f.tell() == 0:
                        f.write(b"0")
                        f.flush()
                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                    locked = True
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            f"Timed out after {timeout}s acquiring lock {lock_path}"
                        )
                    time.sleep(sleep_s)
                    sleep_s = min(0.1, sleep_s * 1.5)
        else:
            import fcntl  # noqa: PLC0415

            sleep_s = 0.02
            while True:
                try:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    locked = True
                    break
                except (BlockingIOError, OSError):
                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            f"Timed out after {timeout}s acquiring lock {lock_path}"
                        )
                    time.sleep(sleep_s)
                    sleep_s = min(0.1, sleep_s * 1.5)
        yield
    finally:
        if locked:
            try:
                if os.name == "nt":
                    import msvcrt  # noqa: PLC0415

                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl  # noqa: PLC0415

                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        f.close()


def save_wave_state(state: dict[str, Any], state_path: Path | None = None) -> None:
    target_path = state_path or WAVE_STATE_PATH
    target_path.parent.mkdir(parents=True, exist_ok=True)
    state["updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    tmp_path = target_path.parent / (
        f".{target_path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    payload = json.dumps(state, ensure_ascii=False, indent=2) + "\n"
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        for attempt in range(5):
            try:
                os.replace(tmp_path, target_path)
                break
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.05)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def update_wave_state(
    mutator: Callable[[dict[str, Any]], None],
    state_path: Path | None = None,
    staging_dir: Path | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    """Lock `wave_state.json`, reload latest state from disk, apply `mutator`, and save atomically."""
    target_path = state_path or WAVE_STATE_PATH
    with _state_file_lock(target_path, timeout=timeout):
        latest = load_wave_state(state_path=target_path, staging_dir=staging_dir)
        mutator(latest)
        save_wave_state(latest, state_path=target_path)
        return latest


def build_chapter_state_entry(
    ch: int,
    rev_info: dict[str, Any],
    run_reviewer: bool,
    raw_sha256: str | None = None,
    taxonomy_sha256: str | None = None,
    shard_raw_hashes: dict[str, str] | None = None,
) -> dict[str, Any]:
    enr_path = ENRICHED_DIR / f"ch{ch:02d}_enriched.jsonl"
    enr_recs: list[dict[str, Any]] = []
    if enr_path.is_file():
        try:
            enr_recs = load_jsonl(enr_path)
        except Exception:
            enr_recs = []
    pass_cnt = sum(
        1 for r in enr_recs if isinstance(r.get("audit"), dict) and r["audit"].get("status") == "pass"
    )
    fix_cnt = sum(
        1
        for r in enr_recs
        if isinstance(r.get("audit"), dict) and r["audit"].get("status") == "auto_fixed"
    )
    flg_cnt = sum(
        1
        for r in enr_recs
        if isinstance(r.get("audit"), dict) and r["audit"].get("status") == "flagged"
    )

    raw_verdict = rev_info.get("verdict")
    if isinstance(raw_verdict, str) and raw_verdict.strip():
        verdict = raw_verdict.strip()
    else:
        # Fail-closed when reviewer was expected but verdict is missing/empty
        verdict = "VALIDATED_NO_REVIEW" if not run_reviewer else "UNREVIEWED_ERROR"

    if verdict == "APPROVED":
        ch_status = "approved"
    elif verdict == "VALIDATED_NO_REVIEW":
        ch_status = "validated"
    elif verdict in {
        "PRECHECK_FAILED",
        "ENRICH_FAILED",
        "VALIDATE_FAILED",
        "EXPORT_FAILED",
        "UNREVIEWED_ERROR",
    }:
        ch_status = "failed"
    else:
        ch_status = "rejected"

    entry: dict[str, Any] = {
        "chapter": ch,
        "status": ch_status,
        "verdict": verdict,
        "total": len(enr_recs),
        "pass": pass_cnt,
        "auto_fixed": fix_cnt,
        "flagged": flg_cnt,
        "sampled_pass_count": rev_info.get("sampled_pass_count", 0),
        "false_pass_count": rev_info.get("false_pass_count", 0),
        "review_report": rev_info.get("report_path", ""),
        "script_version": SCRIPT_VERSION,
    }
    if raw_sha256:
        entry["raw_sha256"] = raw_sha256
    if taxonomy_sha256:
        entry["taxonomy_sha256"] = taxonomy_sha256
    if shard_raw_hashes:
        entry["shard_raw_hashes"] = dict(shard_raw_hashes)
    if "review_unit_chapters" in rev_info:
        entry["review_unit_chapters"] = list(rev_info["review_unit_chapters"])
    if "initial_false_pass_count" in rev_info:
        entry["initial_false_pass_count"] = int(rev_info["initial_false_pass_count"])
    if "post_patch_repro_passed" in rev_info:
        entry["post_patch_repro_passed"] = bool(rev_info["post_patch_repro_passed"])
    if rev_info.get("error"):
        entry["error"] = str(rev_info["error"])
    return entry


def _load_taxonomy_yaml(python_bin: str, taxonomy_path: Path) -> dict[str, Any]:
    try:
        import yaml  # noqa: PLC0415

        return yaml.safe_load(taxonomy_path.read_text(encoding="utf-8"))
    except ModuleNotFoundError:
        proc = subprocess.run(
            [
                python_bin,
                "-c",
                "import json, pathlib, sys, yaml; print(json.dumps(yaml.safe_load(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8')), ensure_ascii=True))",
                str(taxonomy_path),
            ],
            env={**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"},
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=30,
        )
        return json.loads(proc.stdout)


def _collect_item_names(node: Any) -> list[str]:
    """Recursively extract item names from list-of-dicts, list-of-str, or nested dict groupings."""
    out: list[str] = []
    if isinstance(node, list):
        for item in node:
            if isinstance(item, dict) and isinstance(item.get("name"), str):
                out.append(item["name"])
            elif isinstance(item, str):
                out.append(item)
            else:
                out.extend(_collect_item_names(item))
    elif isinstance(node, dict):
        if isinstance(node.get("name"), str):
            out.append(node["name"])
        else:
            for val in node.values():
                out.extend(_collect_item_names(val))
    elif node is not None:
        out.append(str(node))
    return out


def _is_leaf_item_list(node: Any) -> bool:
    return isinstance(node, list) and all(
        isinstance(item, str) or (isinstance(item, dict) and isinstance(item.get("name"), str))
        for item in node
    )


def _format_taxonomy_tree(node: Any, indent: int = 2) -> list[str]:
    """Recursively format arbitrarily nested taxonomy dict/list groupings into Markdown bullets."""
    prefix = " " * indent
    lines: list[str] = []
    if isinstance(node, dict):
        if isinstance(node.get("name"), str):
            lines.append(f"{prefix}- {node['name']}")
            return lines
        for key, val in node.items():
            if _is_leaf_item_list(val):
                lines.append(f"{prefix}- `{key}`: {_collect_item_names(val)}")
            elif isinstance(val, dict) and isinstance(val.get("name"), str):
                lines.append(f"{prefix}- `{key}`: {[val['name']]}")
            elif isinstance(val, dict):
                lines.append(f"{prefix}- `{key}`:")
                lines.extend(_format_taxonomy_tree(val, indent=indent + 2))
            elif isinstance(val, list):
                lines.append(f"{prefix}- `{key}`: {_collect_item_names(val)}")
            else:
                lines.append(f"{prefix}- `{key}`: {val}")
    elif isinstance(node, list):
        names = _collect_item_names(node)
        if names:
            lines.append(f"{prefix}- {names}")
    elif node is not None:
        lines.append(f"{prefix}- {node}")
    return lines


def build_taxonomy_summary(
    python_bin: str,
    taxonomy_path: Path | None = None,
) -> str:
    data = _load_taxonomy_yaml(python_bin, taxonomy_path or TAXONOMY_PATH)
    lines: list[str] = ["### 受控词表摘要 (`taxonomy.yaml`)"]
    domain_names = _collect_item_names(data["domains"])
    lines.append(f"- **domains** (单选): {domain_names}")
    lines.append("- **topics** (1~2 个，第 1 个必须属于所选 domain):")
    lines.extend(_format_taxonomy_tree(data["topics"], indent=2))

    methods_root = data["methods"]
    if isinstance(methods_root, list):
        lines.append(
            f"- **methods** (平铺选 1~3 个，不可重复): {_collect_item_names(methods_root)}"
        )
    elif isinstance(methods_root, dict):
        lines.append("- **methods** (跨组混选 1~3 个，不可重复):")
        lines.extend(_format_taxonomy_tree(methods_root, indent=2))

    diff_desc = ", ".join(
        f"{d['level']}-{d['name']}" if isinstance(d, dict) else str(d)
        for d in data["difficulty"]
    )
    lines.append(f"- **difficulty** (严格整数): {diff_desc}")
    visual_names = _collect_item_names(data["visual"])
    lines.append(
        f"- **visual** (单选；`source_images` 非空严禁为 `纯文字`，空必须为 `纯文字`): {visual_names}"
    )
    format_names = _collect_item_names(data["format"])
    lines.append(f"- **format** (单选): {format_names}")
    lines.append("- **extra_tags**: 0~2 个字符串，2~8 字符，不含 `#`，禁止与上述受控词表重名。")
    return "\n".join(lines)


def find_missing_hint_ids(records: list[dict[str, Any]]) -> list[str]:
    """Identify records with empty `book_solution_hint` or `MISSING_SOLUTION_HINT` flag."""
    missing: list[str] = []
    for r in records:
        if not isinstance(r, dict):
            continue
        raw_hint = r.get("book_solution_hint")
        hint = raw_hint.strip() if isinstance(raw_hint, str) else ""
        raw_flags = r.get("ocr_precheck_flags")
        flags = raw_flags if isinstance(raw_flags, (list, tuple, set)) else []
        if not hint or "MISSING_SOLUTION_HINT" in flags:
            rid = r.get("id")
            if isinstance(rid, str) and rid:
                missing.append(rid)
    return missing


def chunk_list(items: list[Any], size: int) -> list[list[Any]]:
    n = max(1, int(size))
    return [items[i : i + n] for i in range(0, len(items), n)]


def build_enrich_prompt(item: dict[str, Any], taxonomy_summary: str) -> str:
    ch = item["chapter"]
    shard_label = item["shard_label"]
    out_rel = item["output_rel"]
    expected_ids = item["expected_ids"]
    suspect_slice = item["suspect_slice"]
    missing_hint_ids: list[str] = item.get("missing_hint_ids") or []

    missing_hint_note = ""
    if missing_hint_ids:
        missing_hint_note = (
            f"\n> ⚠️ **无参考答案特别注意**：本分片中以下 {len(missing_hint_ids)} 题 "
            f"`book_solution_hint` 为空或含 `MISSING_SOLUTION_HINT` 标记：`{json.dumps(missing_hint_ids, ensure_ascii=False)}`。\n"
            "> 严禁偷懒标 `flagged`！必须独立推导并用 Python 验算来核查可解性与标签。\n"
        )

    suspect_block = (
        json.dumps(suspect_slice, ensure_ascii=False, indent=2)
        if suspect_slice
        else "（本分片无 symbol_audit 预警记录，仍需逐题独立核验）"
    )

    return f"""你是 Stage 2 题目精标与体检工程师（Enricher），负责完成第 {ch:02d} 章分片 `{shard_label}` 的精标、OCR 核验与落盘。

## 1. 目标范围与输出路径
- 读取原始文件：`staging/ch{ch:02d}_raw.jsonl`
- 本分片负责题号（共 {len(expected_ids)} 题，必须 1-to-1 完整覆盖、按 ID 升序输出，不得遗漏或多余）：
  `{expected_ids[0]}` .. `{expected_ids[-1]}`
  完整 ID 列表：`{json.dumps(expected_ids, ensure_ascii=False)}`
- 输出目标路径（**必须使用 `write_file` 工具写入，严禁使用 shell 重定向写文件**）：
  `{out_rel}`（JSONL 格式，每行 1 个 JSON 对象，UTF-8 无 BOM）
{missing_hint_note}
## 2. 符号硬比对预警（`staging/symbol_audit/ch{ch:02d}_symbol_audit.json` 本分片命中）
```json
{suspect_block}
```

## 3. 核心业务规则（必须严格遵守）
1. **配图与视觉核验**：只要 `source_images` 非空，必须用 `read_file` 逐张打开原始配图进行多模态核验；`tags.visual` 严禁填 `纯文字`。注意区分“印刷正常涂满阴影”与真实缺失/错图，严禁幻觉误判 `flagged`。
2. **算式/推理实算**：结合 `book_solution_hint` 与数学推演（必要时可用只读 Python 命令算数值/组合数）核对题干数据自洽性与可解性。
3. **100% 确凿 OCR 自动修复 (`auto_fixed`)**：
   - 仅当原题 `question` 存在**100% 确凿**的 OCR 错字/漏字/字母误识（经配图 + 原书解析 + 数学计算三重实证），才允许修改 `question`，且必须设置：
     - `audit.status = "auto_fixed"`, `audit.ocr_fixed = true`
     - `audit.original_question` = 修改前原文（须与 `question` 不同）
     - `audit.fix_reason` = 详细修改依据
   - 严禁篡改无误题干的文风，严禁修改 `id`, `chapter`, `chapter_title`, `source_images`, `book_solution_hint`。
4. **疑难隔离 (`flagged`)**：
   - 仅当题目存在真实配图缺失、图文根本矛盾、条件严重缺失导致无法独立求解且无法通过明确 OCR 修字还原时，设为 `audit.status = "flagged"`, `audit.solvable = false`，并写明具体 `audit.flag_reason`。
5. **题干纯净度**：`question` 严禁出现 `<details>`/`<summary>`、`## 解析`、`答案:`、`例 N` 前缀、竞赛括号出处残片或 Markdown 图片语法 `![]()`。
6. **每条记录必须包含的顶层键**：
   `id`, `chapter`, `chapter_title`, `question`, `source_images`, `book_solution_hint`, `tags`, `audit`
   其中 `audit.verified_by` 只能从 `["vision_diagram_check", "solution_crosscheck", "python_calc", "symbol_set_check", "crop_check"]` 中选取非空列表。

{taxonomy_summary}

## 4. 完成动作
使用 `write_file` 将全部 {len(expected_ids)} 条合法 JSON 记录写入 `{out_rel}` 后，调用 `finish` 工具返回符合 schema 的摘要对象。"""


def build_fix_validate_prompt(ch: int, err_text: str) -> str:
    return f"""你是 Stage 2 校验修复工程师。第 {ch:02d} 章在运行 `scripts/validate_enriched.py --chapters {ch} --merge-shards` 时校验失败。

## 错误输出
```text
{err_text[:6000]}
```

## 修复要求
1. 检查 `staging/enriched/shards/ch{ch:02d}_p*.jsonl`（若存在）或 `staging/enriched/ch{ch:02d}_enriched.jsonl`，对照 `staging/ch{ch:02d}_raw.jsonl` 与 `taxonomy.yaml` 定位所有报错条目。
2. 必须使用 `edit_file` 或 `write_file` 修正对应分片/文件（如果分片存在，**必须修改分片文件 `staging/enriched/shards/ch{ch:02d}_p*.jsonl`**，避免 `--merge-shards` 重新覆盖）。
3. 严禁修改 `staging/ch{ch:02d}_raw.jsonl`、`taxonomy.yaml` 或原始文件。
4. 修复完成后，调用 `finish` 工具返回符合 schema 的 JSON 对象。"""


def build_review_prompt(
    unit_chapters: list[int],
    report_rel: str,
    missing_hint_by_ch: dict[int, list[str]] | None = None,
) -> str:
    ch_tags = ", ".join(f"ch{c:02d}" for c in unit_chapters)
    missing_ids: list[str] = []
    if missing_hint_by_ch:
        for ch in unit_chapters:
            missing_ids.extend(missing_hint_by_ch.get(ch, []))

    missing_hint_clause = ""
    if missing_ids:
        missing_hint_clause = (
            f"以及以下无参考答案题（`MISSING_SOLUTION_HINT`）：`{json.dumps(missing_ids, ensure_ascii=False)}`，"
        )

    return f"""你是独立对抗审查员（Adversarial Reviewer, `model="pro"`），负责审查 {ch_tags} 的 Stage 2-3 产出。

## 1. 审查范围与文件
对以下章节逐章检查：
- 合并产物：`staging/enriched/chXX_enriched.jsonl`
- 原始对照：`staging/chXX_raw.jsonl` 与 `staging/symbol_audit/chXX_symbol_audit.json`
- 审核报告：`reports/chXX_audit_report.md`、`reports/chXX_ocr_fixes.md`
- Stage 3 交付与隔离：`output/chXX_<净短名>/` 与 `flagged/chXX_<净短名>/`

## 2. 必须执行的 3 项审查任务
1. **100% 复核所有 `auto_fixed` 与 `flagged` 题目**：
   - 如有配图，必须用 `read_file` 打开原始图片核验，严防把正常涂色/正常阴影/正常配图误标为 `flagged`。
   - 核验所有 `auto_fixed` 修改依据是否 100% 确凿，且 `question` 已同步更新到 `output/`。
2. **对抗性 False-Pass 猎杀（抽检高风险 `pass` 题）**：
   - 结合 `symbol_audit` 中的 `CIRCLED_NUMBER_MISMATCH`、`NEAR_MISS_COMBO`、`ISOLATED_QUESTION_POINT` 预警题{missing_hint_clause}打开配图或用 Python 实算抽检高风险 `pass` 题，记录抽检数 `sampled_pass_count` 与漏网硬错数 `false_pass_count`。
3. **`output/` 与 `flagged/` 隔离核验**：
   - `output/chXX_*/` 仅含 `pass` 和 `auto_fixed`，`problems.jsonl` 仅含 `id, chapter, question, images, tags`，绝不含任何 `flagged` 题目、图片或 `.md`。
   - `flagged/chXX_*/` 在有 `flagged` 题时完整包含隔离题、`flag_reason`、引用块与配图；在 `flagged == 0` 时不得存在空目录。

## 3. 核心审查纪律：无 Repro 不挑刺（Strict Empirical Rule）
- 严禁纯文字猜测或文风洁癖式驳回！
- 若全部通过，设 `verdict = "APPROVED"`，`issues = []`，`repro_scripts = []`。
- 若给出 `verdict = "REJECTED"`，**必须**用 `write_file` 在 `tests/repro/` 下编写至少 1 个独立可执行 Python Repro 脚本（例如 `tests/repro/repro_ch{unit_chapters[0]:02d}_<issue>.py`），用 `run_command` 运行该脚本确认其产生确定性失败（Exit Code != 0），并在 `repro_scripts` 中返回相对路径列表。

## 4. 交付物
使用 `write_file` 将完整审查分析报告写入 `{report_rel}`，随后调用 `finish` 返回符合 schema 的 JSON 对象。

## 5. 效率与防超时要求
- 将隔离核验、Schema/报告一致性校验与 Python 数学抽检合并写入 **1 个临时批处理脚本**（保存在自身 scratch 目录中）一次性运行，避免碎片化多轮调用。
- 仅检查目标章节自身产物与对应配图，**不要**读取无关章节报告或重复跑全仓库 `unittest`。
- 控制单审查单元在 **3~5 分钟、10 轮工具调用以内**快速完成报告落盘并立即调用 `finish`，防止长耗时触发 OAuth 401 过期。"""


def build_patch_prompt(
    unit_chapters: list[int],
    issues: list[str],
    repro_scripts: list[str],
    failure_logs: str,
) -> str:
    ch_tags = ", ".join(f"ch{c:02d}" for c in unit_chapters)
    return f"""你是定向修复工程师（Patch Worker），仅负责修复 {ch_tags} 被 Reviewer Repro 脚本实证的缺陷。

## 1. 失败的 Repro 脚本与日志
- Repro 脚本：{json.dumps(repro_scripts, ensure_ascii=False)}
- 阻塞问题列表：{json.dumps(issues, ensure_ascii=False)}
- 失败日志摘要：
```text
{failure_logs[:6000]}
```

## 2. 修复约束
1. 阅读上述 Repro 脚本与对应章节 `staging/enriched/shards/chXX_p*.jsonl`（若有分片则**必须修改分片文件**，否则修改 `staging/enriched/chXX_enriched.jsonl`）。
2. 遵循最小补丁原则，使用 `edit_file` / `write_file` 仅修复使 Repro 脚本通过（Exit Code = 0）所需的错误记录；**严禁修改 Repro 脚本本身**，严禁修改 `staging/chXX_raw.jsonl`、`taxonomy.yaml` 或 `scripts/extract_raw.py`。
3. 修复完成后，调用 `finish` 返回符合 schema 的 JSON 对象。"""


def group_chapters_for_review(
    chapters: list[int],
    counts_by_ch: dict[int, int],
    img_counts_by_ch: dict[int, int],
) -> list[list[int]]:
    """Large or diagram-heavy chapters get standalone Pro reviewers; 2~3 small chapters merge."""
    units: list[list[int]] = []
    small_buf: list[int] = []
    small_q_sum = 0

    for ch in chapters:
        q_cnt = counts_by_ch.get(ch, 0)
        img_cnt = img_counts_by_ch.get(ch, 0)
        if q_cnt >= 45 or img_cnt >= 15:
            if small_buf:
                units.append(small_buf)
                small_buf = []
                small_q_sum = 0
            units.append([ch])
        else:
            if small_buf and (len(small_buf) >= 3 or small_q_sum + q_cnt > 65):
                units.append(small_buf)
                small_buf = []
                small_q_sum = 0
            small_buf.append(ch)
            small_q_sum += q_cnt

    if small_buf:
        units.append(small_buf)
    return units


async def main() -> None:
    run_args = globals().get("args") or {}
    python_bin = resolve_python_bin()
    log(f"Using Python interpreter: {python_bin} (wave_workflow v{SCRIPT_VERSION})")

    skill_scripts_dir = run_args.get("skill_scripts_dir")
    wave_id = run_args.get("wave")
    explicit_chapters = run_args.get("chapters")
    shard_size = int(run_args.get("shard_size", 25))
    batch_concurrency = int(run_args.get("batch_concurrency", 4))
    review_concurrency = max(1, int(run_args.get("review_concurrency", 1)))
    skip_completed = bool(run_args.get("skip_completed", True))
    run_reviewer = bool(run_args.get("run_reviewer", True))
    max_fix_rounds = int(run_args.get("max_fix_rounds", 1))
    repro_timeout = int(run_args.get("repro_timeout", 120))
    cli_timeout = int(run_args.get("cli_timeout", 300))
    enrich_retries = max(0, int(run_args.get("enrich_retries", 0)))
    mark_pilot = bool(run_args.get("mark_pilot", False))
    target_wave_weight = float(run_args.get("wave_target_qs", 250))

    state = load_wave_state()
    empty_set = set(state.get("empty_chapters", []))
    pilot_set = {int(c) for c in state.get("pilot_completed", [])}
    extra_excluded = {
        _parse_chapter_num(c, "args.exclude_chapters")
        for c in (run_args.get("exclude_chapters") or [])
    }
    used_dynamic_plan = False

    if explicit_chapters:
        target_chapters = sorted(
            {_parse_chapter_num(c, "args.chapters") for c in explicit_chapters}
        )
        if extra_excluded:
            skipped_extra = [c for c in target_chapters if c in extra_excluded]
            if skipped_extra:
                log(f"[SKIP] Excluding chapter(s) via args.exclude_chapters: {skipped_extra}")
                target_chapters = [c for c in target_chapters if c not in extra_excluded]
        run_label = build_custom_run_label(target_chapters)
    elif wave_id is not None:
        wid = int(wave_id)
        run_label = f"wave_{wid}"
        if WAVES_CONFIG_PATH.is_file():
            waves_map = load_waves_from_file(WAVES_CONFIG_PATH)
        else:
            used_dynamic_plan = True
            dyn_exclude = (pilot_set if skip_completed else set()) | extra_excluded
            waves_map, detected_empty = plan_balanced_waves(
                STAGING_DIR,
                target_wave_weight=target_wave_weight,
                exclude_chapters=dyn_exclude,
            )
            empty_set = set(detected_empty)
            state["empty_chapters"] = sorted(empty_set)
        if wid not in waves_map:
            raise ValueError(
                f"Invalid wave {wid}; available wave IDs: {sorted(waves_map.keys())}"
            )
        target_chapters = list(waves_map[wid])
        if not used_dynamic_plan:
            if extra_excluded:
                skipped_extra = [c for c in target_chapters if c in extra_excluded]
                if skipped_extra:
                    log(
                        f"[SKIP] Excluding chapter(s) via args.exclude_chapters: {skipped_extra}"
                    )
                    target_chapters = [c for c in target_chapters if c not in extra_excluded]
            if skip_completed and pilot_set:
                skipped_pilot = [c for c in target_chapters if c in pilot_set]
                if skipped_pilot:
                    log(f"[SKIP] Excluding pilot_completed chapter(s): {skipped_pilot}")
                    target_chapters = [c for c in target_chapters if c not in pilot_set]
    else:
        raise ValueError("Args must specify 'wave' or 'chapters' ([int, ...]).")

    non_empty_targets = [c for c in target_chapters if c not in empty_set]
    skipped_empty = [c for c in target_chapters if c in empty_set]
    if skipped_empty:
        log(f"[SKIP] Excluding empty chapter(s): {skipped_empty}")
    target_chapters = non_empty_targets
    if not target_chapters:
        log("[SKIP] No non-empty target chapters to process.")
        return

    if used_dynamic_plan:
        prev_wave_chapters = state.get("waves", {}).get(run_label, {}).get("chapters")
        if isinstance(prev_wave_chapters, list):
            prev_norm = sorted({int(c) for c in prev_wave_chapters})
            curr_norm = sorted(set(target_chapters))
            if prev_norm != curr_norm:
                log(
                    f"[WARN] Dynamic wave plan drift detected for {run_label}: "
                    f"previous chapters={prev_norm} != current dynamic chapters={curr_norm}. "
                    "Recommend locking staging/waves.json via `python scripts/init_project.py --plan-waves`."
                )

    curr_taxonomy_sha256 = file_sha256(TAXONOMY_PATH) if TAXONOMY_PATH.is_file() else ""
    raw_hashes: dict[int, str] = {}
    for c in target_chapters:
        raw_p = STAGING_DIR / f"ch{c:02d}_raw.jsonl"
        if raw_p.is_file():
            raw_hashes[c] = file_sha256(raw_p)

    raw_stale_chapters: set[int] = set()
    for c in target_chapters:
        ch_entry = state["chapters"].get(f"ch{c:02d}", {})
        stored_raw_hash = ch_entry.get("raw_sha256")
        curr_raw_hash = raw_hashes.get(c)
        if stored_raw_hash and curr_raw_hash is not None and stored_raw_hash != curr_raw_hash:
            raw_stale_chapters.add(c)

    revalidate_only_chapters: list[int] = []
    if skip_completed:
        active_chapters: list[int] = []
        skipped_chapters: list[int] = []
        for c in target_chapters:
            ch_entry = state["chapters"].get(f"ch{c:02d}", {})
            if ch_entry.get("status") == "approved":
                raw_path = STAGING_DIR / f"ch{c:02d}_raw.jsonl"
                enr_path = ENRICHED_DIR / f"ch{c:02d}_enriched.jsonl"
                stored_hash = ch_entry.get("raw_sha256")
                curr_hash = raw_hashes.get(c)
                raw_up_to_date = False
                if stored_hash:
                    if curr_hash is not None and stored_hash == curr_hash:
                        raw_up_to_date = True
                else:
                    if (
                        enr_path.is_file()
                        and raw_path.is_file()
                        and enr_path.stat().st_mtime_ns >= raw_path.stat().st_mtime_ns
                    ):
                        raw_up_to_date = True

                if raw_up_to_date:
                    stored_tax_hash = ch_entry.get("taxonomy_sha256")
                    if (
                        stored_tax_hash
                        and curr_taxonomy_sha256
                        and stored_tax_hash != curr_taxonomy_sha256
                    ):
                        log(
                            f"[STALE] ch{c:02d} taxonomy.yaml changed -> "
                            "re-validating & re-exporting (skipping Enricher)"
                        )
                        revalidate_only_chapters.append(c)
                        active_chapters.append(c)
                        continue
                    skipped_chapters.append(c)
                    continue
                log(f"[STALE] ch{c:02d} raw content changed -> re-running")
            active_chapters.append(c)
        if skipped_chapters:
            log(f"[RESUME] Skipping already-approved chapters: {skipped_chapters}")
    else:
        active_chapters = list(target_chapters)

    if not active_chapters:
        if mark_pilot:
            def _mark_skipped_pilot(s: dict[str, Any]) -> None:
                existing_pilot = {int(c) for c in s.get("pilot_completed", [])}
                approved_targets = {
                    c
                    for c in target_chapters
                    if s.get("chapters", {}).get(f"ch{c:02d}", {}).get("status") == "approved"
                }
                if approved_targets:
                    s["pilot_completed"] = sorted(existing_pilot | approved_targets)

            state = update_wave_state(_mark_skipped_pilot)
        log("[DONE] All target chapters are already approved in staging/wave_state.json.")
        return

    log(
        f"Target run={run_label}, active_chapters={active_chapters}, "
        f"shard_size={shard_size}, concurrency={batch_concurrency}, "
        f"review_concurrency={review_concurrency}, repro_timeout={repro_timeout}s, "
        f"cli_timeout={cli_timeout}s"
    )

    revalidate_only_set = set(revalidate_only_chapters)
    enrich_target_chapters = [c for c in active_chapters if c not in revalidate_only_set]
    failed_chapters: dict[int, str] = {}
    counts_by_ch: dict[int, int] = {}
    img_counts_by_ch: dict[int, int] = {}
    missing_hint_by_ch: dict[int, list[str]] = {}
    shard_raw_hashes_by_ch: dict[int, dict[str, str]] = {}

    for ch in revalidate_only_chapters:
        prev_hashes = state.get("chapters", {}).get(f"ch{ch:02d}", {}).get("shard_raw_hashes")
        if isinstance(prev_hashes, dict):
            shard_raw_hashes_by_ch[ch] = dict(prev_hashes)
        raw_path = STAGING_DIR / f"ch{ch:02d}_raw.jsonl"
        if raw_path.is_file():
            try:
                reval_raw_recs = load_jsonl(raw_path)
                counts_by_ch[ch] = len(reval_raw_recs)
                img_counts_by_ch[ch] = sum(1 for r in reval_raw_recs if r.get("source_images"))
                missing_hint_by_ch[ch] = find_missing_hint_ids(reval_raw_recs)
            except Exception:
                counts_by_ch[ch] = 0
                img_counts_by_ch[ch] = 0
                missing_hint_by_ch[ch] = []

    # ------------------------------------------------------------------
    # Phase 1: Precheck (per-chapter fault isolation)
    # ------------------------------------------------------------------
    prechecked_chapters: list[int] = []
    if enrich_target_chapters:
        phase("Precheck")
        precheck_script = resolve_script(
            "precheck_geometry_symbols.py", skill_scripts_dir=skill_scripts_dir
        )
        for ch in enrich_target_chapters:
            pre_proc = run_cli(
                [
                    python_bin,
                    str(precheck_script),
                    "--root-dir",
                    str(ROOT_DIR),
                    "--chapters",
                    str(ch),
                ],
                check=False,
                timeout=cli_timeout,
            )
            if pre_proc.returncode != 0:
                pre_err = (pre_proc.stdout + "\n" + pre_proc.stderr).strip()
                failed_chapters[ch] = f"PRECHECK_FAILED: {pre_err[:1000]}"
                log(
                    f"[ERROR] ch{ch:02d} failed precheck_geometry_symbols (rc={pre_proc.returncode}) -> "
                    "recording failed status and continuing remaining chapters."
                )
                pre_fail_entry = build_chapter_state_entry(
                    ch,
                    {"verdict": "PRECHECK_FAILED", "error": pre_err[:1000]},
                    run_reviewer=False,
                    raw_sha256=raw_hashes.get(ch),
                    taxonomy_sha256=curr_taxonomy_sha256,
                )
                state = update_wave_state(
                    lambda s, k=f"ch{ch:02d}", e=pre_fail_entry: s.setdefault("chapters", {}).__setitem__(k, e)
                )
                continue
            prechecked_chapters.append(ch)
    elif revalidate_only_chapters:
        log(
            f"[RESUME] Skipping Precheck & Enrich for taxonomy-only revalidation chapters: "
            f"{revalidate_only_chapters}"
        )

    # Snapshot read-only baselines before any LLM agents run (H2)
    baseline_hashes: dict[Path, str] = {}
    if TAXONOMY_PATH.is_file():
        baseline_hashes[TAXONOMY_PATH] = file_sha256(TAXONOMY_PATH)
    for ch in sorted(set(prechecked_chapters) | revalidate_only_set):
        raw_path = STAGING_DIR / f"ch{ch:02d}_raw.jsonl"
        if raw_path.is_file():
            h = file_sha256(raw_path)
            raw_hashes[ch] = h
            baseline_hashes[raw_path] = h

    # ------------------------------------------------------------------
    # Phase 2: Enrich (sharded + content-aware checkpoint/resume + per-shard isolation)
    # ------------------------------------------------------------------
    enriched_chapters: list[int] = []
    if prechecked_chapters:
        phase("Enrich")
        taxonomy_summary = build_taxonomy_summary(python_bin)
        enrich_tasks: list[dict[str, Any]] = []

        for ch in prechecked_chapters:
            raw_path = STAGING_DIR / f"ch{ch:02d}_raw.jsonl"
            raw_records = load_jsonl(raw_path)
            counts_by_ch[ch] = len(raw_records)
            img_counts_by_ch[ch] = sum(1 for r in raw_records if r.get("source_images"))
            missing_hint_by_ch[ch] = find_missing_hint_ids(raw_records)

            audit_path = SYMBOL_AUDIT_DIR / f"ch{ch:02d}_symbol_audit.json"
            audit_data = json.loads(audit_path.read_text(encoding="utf-8"))
            suspect_by_id = {
                r["id"]: {
                    "id": r["id"],
                    "suspect_reasons": r["suspect_reasons"],
                    "near_miss_combos": r["near_miss_combos"],
                    "diff": r["diff"],
                }
                for r in audit_data.get("records", [])
                if r.get("is_suspect")
            }

            num_shards = max(1, math.ceil(len(raw_records) / max(1, shard_size)))
            if SHARDS_DIR.is_dir():
                strict_shards = _find_chapter_shard_files(ch)
                strict_set = set(strict_shards)
                for cand in sorted(SHARDS_DIR.glob(f"ch{ch:02d}_p*.jsonl")):
                    if cand.is_file() and cand not in strict_set:
                        log(
                            f"[WARN] Ignoring stray non-matching shard file "
                            f"{cand.relative_to(ROOT_DIR)} (expected ch{ch:02d}_p<N>.jsonl)"
                        )
                for stale in strict_shards:
                    m_sh = SHARD_FILE_RE.match(stale.name)
                    if num_shards == 1:
                        stale.unlink()
                        log(f"[CLEANUP] Removed stale shard {stale.relative_to(ROOT_DIR)}")
                    elif m_sh and int(m_sh.group(2)) > num_shards:
                        stale.unlink()
                        log(f"[CLEANUP] Removed stale shard {stale.relative_to(ROOT_DIR)}")

            stored_shard_hashes = (
                state.get("chapters", {}).get(f"ch{ch:02d}", {}).get("shard_raw_hashes")
            )
            ch_has_pending_shards = False
            for shard_idx in range(num_shards):
                slice_recs = raw_records[shard_idx * shard_size : (shard_idx + 1) * shard_size]
                expected_ids = [r["id"] for r in slice_recs]
                if num_shards == 1:
                    shard_label = f"ch{ch:02d}_full"
                    out_path = ENRICHED_DIR / f"ch{ch:02d}_enriched.jsonl"
                    out_rel = f"staging/enriched/ch{ch:02d}_enriched.jsonl"
                else:
                    p_num = shard_idx + 1
                    shard_label = f"ch{ch:02d}_p{p_num}"
                    out_path = SHARDS_DIR / f"ch{ch:02d}_p{p_num}.jsonl"
                    out_rel = f"staging/enriched/shards/ch{ch:02d}_p{p_num}.jsonl"

                curr_slice_hash = _hash_raw_slice(slice_recs)
                shard_raw_hashes_by_ch.setdefault(ch, {})[shard_label] = curr_slice_hash
                stored_slice_hash = (
                    stored_shard_hashes.get(shard_label)
                    if isinstance(stored_shard_hashes, dict)
                    else None
                )
                shard_raw_changed = False
                if stored_slice_hash is not None:
                    if stored_slice_hash != curr_slice_hash:
                        shard_raw_changed = True
                elif ch in raw_stale_chapters and out_path.is_file():
                    if _shard_omits_nonempty_hint(out_path, slice_recs):
                        shard_raw_changed = True

                if (
                    skip_completed
                    and not shard_raw_changed
                    and is_valid_shard_file(out_path, expected_ids, raw_slice=slice_recs)
                ):
                    log(f"[RESUME] Skip valid existing shard {out_rel} ({len(expected_ids)} records)")
                    continue

                if shard_raw_changed:
                    log(f"[STALE] Shard {out_rel} raw slice changed -> re-enriching")

                # Delete stale/invalid output file before launching Enricher so a no-op Enricher
                # cannot silently pass Phase 3 using stale disk files (M4).
                if out_path.is_file():
                    out_path.unlink(missing_ok=True)
                    log(f"[CLEANUP] Removed stale target {out_rel} prior to re-enrich")

                ch_has_pending_shards = True
                suspect_slice = [suspect_by_id[rid] for rid in expected_ids if rid in suspect_by_id]
                shard_missing_hints = find_missing_hint_ids(slice_recs)
                enrich_tasks.append(
                    {
                        "chapter": ch,
                        "shard_label": shard_label,
                        "output_rel": out_rel,
                        "expected_ids": expected_ids,
                        "suspect_slice": suspect_slice,
                        "missing_hint_ids": shard_missing_hints,
                    }
                )

            if num_shards > 1 and ch_has_pending_shards:
                stale_merged = ENRICHED_DIR / f"ch{ch:02d}_enriched.jsonl"
                if stale_merged.is_file():
                    stale_merged.unlink(missing_ok=True)
                    log(
                        f"[CLEANUP] Removed stale merged file staging/enriched/ch{ch:02d}_enriched.jsonl "
                        "prior to sharded re-enrich"
                    )

        enrich_failed_by_ch: dict[int, list[str]] = {}
        if enrich_tasks:
            ENRICHED_DIR.mkdir(parents=True, exist_ok=True)
            SHARDS_DIR.mkdir(parents=True, exist_ok=True)
            batches = chunk_list(enrich_tasks, batch_concurrency)
            log(f"Running {len(enrich_tasks)} Enricher shard(s) across {len(batches)} batch(es)...")

            async def _run_single_enrich_shard(item: dict[str, Any]) -> dict[str, Any]:
                last_err = ""
                for attempt in range(enrich_retries + 1):
                    try:
                        res = await agent(
                            prompt=build_enrich_prompt(item, taxonomy_summary),
                            schema=ENRICH_RESULT_SCHEMA,
                            role=f"Enrich {item['shard_label']}",
                            type_name="self",
                            workspace="inherit",
                            model="flash",
                        )
                        return {"_ok": True, "item": item, "result": res}
                    except Exception as exc:
                        last_err = f"{type(exc).__name__}: {exc}"
                        if attempt < enrich_retries:
                            log(
                                f"[WARN] Enrich shard {item['shard_label']} failed "
                                f"(attempt {attempt + 1}/{enrich_retries + 1}): {last_err} -> retrying..."
                            )
                        else:
                            log(
                                f"[ERROR] Enrich shard {item['shard_label']} failed "
                                f"after {enrich_retries + 1} attempt(s): {last_err}"
                            )
                return {"_ok": False, "item": item, "error": last_err}

            async def _run_enrich_batch(batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
                return await parallel(batch, _run_single_enrich_shard)

            enrich_results_nested = await pipeline(batches, _run_enrich_batch)
            for batch_res in enrich_results_nested:
                for entry in batch_res:
                    if entry.get("_ok"):
                        r = entry["result"]
                        log(
                            f"[ENRICHED] {r['shard']} -> {r['output_path']} "
                            f"(n={r['count']}, pass={r['pass_count']}, auto_fixed={r['auto_fixed_count']}, flagged={r['flagged_count']})"
                        )
                    else:
                        item = entry["item"]
                        ch_fail = item["chapter"]
                        enrich_failed_by_ch.setdefault(ch_fail, []).append(
                            f"{item['shard_label']}: {entry.get('error', 'unknown error')}"
                        )
        else:
            log("[RESUME] All enrich shards already exist and are valid.")

        for ch in prechecked_chapters:
            if ch in enrich_failed_by_ch:
                err_summary = "; ".join(enrich_failed_by_ch[ch])[:1000]
                failed_chapters[ch] = f"ENRICH_FAILED: {err_summary}"
                log(
                    f"[ERROR] ch{ch:02d} failed Enrich phase -> "
                    "recording failed status and continuing remaining chapters."
                )
                enr_fail_entry = build_chapter_state_entry(
                    ch,
                    {"verdict": "ENRICH_FAILED", "error": err_summary},
                    run_reviewer=False,
                    raw_sha256=raw_hashes.get(ch),
                    taxonomy_sha256=curr_taxonomy_sha256,
                )
                state = update_wave_state(
                    lambda s, k=f"ch{ch:02d}", e=enr_fail_entry: s.setdefault("chapters", {}).__setitem__(k, e)
                )
            else:
                enriched_chapters.append(ch)

        _verify_readonly_baselines(baseline_hashes, "Phase 2 (Enrich)")

    # ------------------------------------------------------------------
    # Phase 3: Validate & Export (per-chapter isolation + checkpoint)
    # ------------------------------------------------------------------
    phase("Validate & Export")
    export_script = resolve_script("export_output.py", skill_scripts_dir=skill_scripts_dir)
    validated_chapters: list[int] = []
    phase3_chapters = sorted(set(enriched_chapters) | revalidate_only_set)

    for ch in phase3_chapters:
        val_proc = run_cli(
            build_validate_cmd(ch, python_bin, skill_scripts_dir=skill_scripts_dir),
            check=False,
            timeout=cli_timeout,
        )
        if val_proc.returncode != 0:
            err_msg = (val_proc.stdout + "\n" + val_proc.stderr).strip()
            log(f"[WARN] ch{ch:02d} failed initial validation; launching targeted fix agent...")
            fix_res = await agent(
                prompt=build_fix_validate_prompt(ch, err_msg),
                schema=FIX_VALIDATE_SCHEMA,
                role=f"Fix Validate ch{ch:02d}",
                type_name="self",
                workspace="inherit",
                model="flash",
            )
            log(f"[FIXED] ch{ch:02d}: {fix_res.get('summary', '')}")
            _verify_readonly_baselines(baseline_hashes, f"Phase 3 Fix Validate ch{ch:02d}")
            val_proc = run_cli(
                build_validate_cmd(ch, python_bin, skill_scripts_dir=skill_scripts_dir),
                check=False,
                timeout=cli_timeout,
            )
            if val_proc.returncode != 0:
                err_after = (val_proc.stdout + "\n" + val_proc.stderr).strip()
                failed_chapters[ch] = f"VALIDATE_FAILED: {err_after[:1000]}"
                log(
                    f"[ERROR] ch{ch:02d} still failed validation after fix agent -> "
                    "recording failed status and continuing remaining chapters."
                )
                fail_entry = build_chapter_state_entry(
                    ch,
                    {"verdict": "VALIDATE_FAILED", "error": err_after[:1000]},
                    run_reviewer=False,
                    raw_sha256=raw_hashes.get(ch),
                    taxonomy_sha256=curr_taxonomy_sha256,
                )
                state = update_wave_state(
                    lambda s, k=f"ch{ch:02d}", e=fail_entry: s.setdefault("chapters", {}).__setitem__(k, e)
                )
                continue

        exp_proc = run_cli(
            [
                python_bin,
                str(export_script),
                "--root-dir",
                str(ROOT_DIR),
                "--chapters",
                str(ch),
            ],
            check=False,
            timeout=cli_timeout,
        )
        if exp_proc.returncode != 0:
            exp_err = (exp_proc.stdout + "\n" + exp_proc.stderr).strip()
            failed_chapters[ch] = f"EXPORT_FAILED: {exp_err[:1000]}"
            log(
                f"[ERROR] ch{ch:02d} failed export_output -> "
                "recording failed status and continuing remaining chapters."
            )
            exp_fail_entry = build_chapter_state_entry(
                ch,
                {"verdict": "EXPORT_FAILED", "error": exp_err[:1000]},
                run_reviewer=False,
                raw_sha256=raw_hashes.get(ch),
                taxonomy_sha256=curr_taxonomy_sha256,
            )
            state = update_wave_state(
                lambda s, k=f"ch{ch:02d}", e=exp_fail_entry: s.setdefault("chapters", {}).__setitem__(k, e)
            )
            continue

        validated_chapters.append(ch)
        val_entry = build_chapter_state_entry(
            ch,
            {"verdict": "VALIDATED_NO_REVIEW"},
            run_reviewer=False,
            raw_sha256=raw_hashes.get(ch),
            taxonomy_sha256=curr_taxonomy_sha256,
            shard_raw_hashes=shard_raw_hashes_by_ch.get(ch),
        )
        state = update_wave_state(
            lambda s, k=f"ch{ch:02d}", e=val_entry: s.setdefault("chapters", {}).__setitem__(k, e)
        )
        log(f"[CHECKPOINT] ch{ch:02d} validated & exported -> persisted to wave_state.json")

    _verify_readonly_baselines(baseline_hashes, "Phase 3 (Validate & Export)")

    # ------------------------------------------------------------------
    # Phase 4 & 5: Adversarial Review + Triage & Auto-Patch
    # ------------------------------------------------------------------
    review_by_ch: dict[int, dict[str, Any]] = {}
    absorbed_repros: list[str] = []

    if run_reviewer and validated_chapters:
        phase("Adversarial Review & Triage")
        TEAMWORK_REVIEWS_DIR.mkdir(parents=True, exist_ok=True)
        TESTS_REPRO_DIR.mkdir(parents=True, exist_ok=True)
        review_units = group_chapters_for_review(validated_chapters, counts_by_ch, img_counts_by_ch)
        rev_batches = chunk_list(review_units, review_concurrency)
        log(
            f"Launching {len(review_units)} Pro Reviewer unit(s) across "
            f"{len(rev_batches)} batch(es) (review_concurrency={review_concurrency})..."
        )

        def _unit_label(chs: list[int]) -> str:
            return f"ch{chs[0]:02d}" if len(chs) == 1 else f"ch{chs[0]:02d}-ch{chs[-1]:02d}"

        async def _run_review_batch(batch: list[list[int]]) -> list[dict[str, Any]]:
            return await parallel(
                batch,
                lambda chs: agent(
                    prompt=build_review_prompt(
                        chs,
                        f".agents/teamwork/wave_reviews/{run_label}_review_{_unit_label(chs)}.md",
                        missing_hint_by_ch=missing_hint_by_ch,
                    ),
                    schema=REVIEW_RESULT_SCHEMA,
                    role=f"Review {_unit_label(chs)}",
                    type_name="self",
                    workspace="inherit",
                    model="pro",
                ),
            )

        for batch_idx, batch in enumerate(rev_batches, start=1):
            log(f"[REVIEW] Batch {batch_idx}/{len(rev_batches)}: {[_unit_label(chs) for chs in batch]}")
            batch_reviews = await _run_review_batch(batch)
            _verify_readonly_baselines(baseline_hashes, f"Phase 4 Review batch {batch_idx}")
            padded_reviews: list[Any] = list(batch_reviews) + [{}] * max(
                0, len(batch) - len(batch_reviews)
            )

            for unit_chs, raw_rev in zip(batch, padded_reviews):
                chs = list(unit_chs)
                label = _unit_label(chs)
                rev = raw_rev if isinstance(raw_rev, dict) else {}

                # Authoritative unit binding (H3): verify Reviewer echoed exact assigned chapters
                echoed_raw = rev.get("chapters")
                echoed_parsed: list[int] = []
                has_invalid_echo = not isinstance(echoed_raw, list)
                if isinstance(echoed_raw, list):
                    for c in echoed_raw:
                        if not isinstance(c, bool) and (
                            isinstance(c, int) or (isinstance(c, str) and c.strip().isdigit())
                        ):
                            echoed_parsed.append(int(c))
                        else:
                            has_invalid_echo = True
                echoed_norm = sorted(set(echoed_parsed))

                sampled_pass_count = int(rev.get("sampled_pass_count", 0) or 0)
                initial_false_pass_count = int(rev.get("false_pass_count", 0) or 0)
                report_path = str(rev.get("report_path") or "")
                post_patch_repro_passed = False

                if has_invalid_echo or echoed_norm != sorted(chs):
                    log(
                        f"[TRIAGE][WARN] {label}: Reviewer echoed chapters {echoed_raw} != assigned {chs} "
                        "-> rejecting review result"
                    )
                    verdict = "REJECTED"
                    issues = [
                        f"Reviewer echoed chapters {echoed_raw!r} != assigned {chs}"
                    ]
                else:
                    verdict = str(rev.get("verdict") or "").strip() or "UNREVIEWED_ERROR"
                    issues = [str(x) for x in (rev.get("issues") or [])]
                    repros = [
                        str(p).strip() for p in (rev.get("repro_scripts") or []) if str(p).strip()
                    ]

                    # L7: Contradictory APPROVED with false_pass_count > 0 -> REJECTED
                    contradictory_approved = False
                    if verdict == "APPROVED" and initial_false_pass_count > 0:
                        log(
                            f"[TRIAGE][WARN] {label}: Contradictory APPROVED with "
                            f"false_pass_count={initial_false_pass_count} -> overridden to REJECTED"
                        )
                        verdict = "REJECTED"
                        contradictory_approved = True
                        issues.append(
                            f"Contradictory APPROVED with false_pass_count={initial_false_pass_count}"
                        )

                    if verdict == "REJECTED" and not repros:
                        if contradictory_approved:
                            log(
                                f"[TRIAGE] {label}: Keeping REJECTED due to contradictory "
                                f"false_pass_count={initial_false_pass_count}."
                            )
                        else:
                            log(
                                f"[TRIAGE] {label}: Reviewer returned REJECTED without repro scripts -> "
                                "overridden to APPROVED per Strict Empirical Rule."
                            )
                            verdict = "APPROVED"

                    if verdict == "REJECTED" and repros:
                        executed_count = 0
                        ignored_repros: list[str] = []
                        invalid_repros: list[tuple[str, str]] = []
                        failing_repros: list[str] = []
                        valid_repro_paths: dict[str, Path] = {}
                        failure_logs_parts: list[str] = []

                        # R2-1/R2-2/R2-5: Snapshot unit artifacts and complete tests/repro tree
                        # BEFORE executing any Reviewer repro script so side-effect mutations are
                        # detected, immediately restored, and never baked into initial_unit_snapshot.
                        initial_unit_snapshot = _snapshot_unit_files(chs)
                        initial_unit_fp = _fingerprint_unit_artifacts(chs)
                        repro_snapshot = _snapshot_repro_dir()
                        round_snapshots: list[dict[str, Any]] = []
                        try:
                            for rp in repros:
                                rp_path, err_reason = _validate_repro_path(rp)
                                if rp_path is None:
                                    ignored_repros.append(rp)
                                    log(
                                        f"[TRIAGE] Ignoring rejected/invalid repro path ({err_reason}): {rp}"
                                    )
                                    continue
                                executed_count += 1
                                rp_proc = run_cli(
                                    [python_bin, str(rp_path)],
                                    check=False,
                                    timeout=repro_timeout,
                                    env=_build_repro_env(),
                                )
                                init_unit_diff = _diff_unit_fingerprints(
                                    initial_unit_fp, _fingerprint_unit_artifacts(chs)
                                )
                                init_repro_tampered = _verify_and_restore_repro_snapshot(
                                    repro_snapshot
                                )
                                if init_unit_diff or init_repro_tampered:
                                    if init_unit_diff:
                                        _restore_unit_files(chs, initial_unit_snapshot)
                                    reason_code = (
                                        "MUTATED_UNIT_ARTIFACTS"
                                        if init_unit_diff
                                        else "MUTATED_REPRO_DIR"
                                    )
                                    invalid_repros.append((rp, reason_code))
                                    details: list[str] = []
                                    if init_unit_diff:
                                        details.append(
                                            f"unit artifacts: {'; '.join(init_unit_diff[:5])}"
                                        )
                                    if init_repro_tampered:
                                        details.append(
                                            f"tests/repro: {'; '.join(init_repro_tampered[:5])}"
                                        )
                                    log(
                                        f"[TRIAGE][INVALID_REPRO][TAMPER] {label}: {rp} mutated "
                                        f"workspace during initial execution ({'; '.join(details)}) "
                                        "-> restored & marked invalid"
                                    )
                                    continue
                                if rp_proc.returncode != 0:
                                    invalid_reason = _is_invalid_repro_crash(rp_proc)
                                    if invalid_reason is not None:
                                        invalid_repros.append((rp, invalid_reason))
                                        log(
                                            f"[TRIAGE][INVALID_REPRO] {label}: {rp} failed with "
                                            f"{invalid_reason} (rc={rp_proc.returncode})"
                                        )
                                    else:
                                        failing_repros.append(rp)
                                        valid_repro_paths[rp] = rp_path
                                        failure_logs_parts.append(
                                            f"=== {rp} (rc={rp_proc.returncode}) ===\n"
                                            f"{rp_proc.stdout}\n{rp_proc.stderr}"
                                        )

                            # H1: Catch any malicious Repro tampering with read-only raw/taxonomy immediately
                            _verify_readonly_baselines(
                                baseline_hashes, f"Initial repro execution {label}"
                            )
                            initial_failing_repros = list(failing_repros)

                            if not failing_repros and invalid_repros:
                                log(
                                    f"[TRIAGE][INVALID_REPRO] {label}: {len(invalid_repros)} repro script(s) "
                                    f"invalid/crashed/tampered ({invalid_repros}) -> "
                                    "REJECTED_INVALID_REPRO (skipping Patcher)."
                                )
                                verdict = "REJECTED_INVALID_REPRO"
                            elif not failing_repros and executed_count == 0:
                                if contradictory_approved:
                                    log(
                                        f"[TRIAGE] {label}: No valid executable repro scripts "
                                        f"({len(ignored_repros)} ignored/rejected) for contradictory APPROVED "
                                        "-> keeping REJECTED."
                                    )
                                    verdict = "REJECTED"
                                else:
                                    log(
                                        f"[TRIAGE] {label}: No valid executable repro scripts "
                                        f"({len(ignored_repros)} ignored/rejected) -> overridden to APPROVED "
                                        "per Strict Empirical Rule."
                                    )
                                    verdict = "APPROVED"
                            elif not failing_repros:
                                if contradictory_approved:
                                    log(
                                        f"[TRIAGE] {label}: All {executed_count} executed repro script(s) "
                                        "exited 0, but keeping REJECTED due to contradictory false_pass_count."
                                    )
                                    verdict = "REJECTED"
                                else:
                                    log(
                                        f"[TRIAGE] {label}: All {executed_count} executed repro script(s) "
                                        "exited 0 -> APPROVED."
                                    )
                                    verdict = "APPROVED"
                            else:
                                if invalid_repros:
                                    log(
                                        f"[TRIAGE][WARN] {label}: {len(failing_repros)} valid failing repro(s) "
                                        f"will be patched despite {len(invalid_repros)} invalid repro(s)."
                                    )
                                for round_idx in range(1, max_fix_rounds + 1):
                                    log(
                                        f"[PATCH] {label} round {round_idx}/{max_fix_rounds} for {failing_repros}"
                                    )
                                    if round_idx == 1:
                                        pre_patch_snapshot = initial_unit_snapshot
                                    else:
                                        pre_patch_snapshot = _snapshot_unit_files(chs)
                                        round_snapshots.append(pre_patch_snapshot)

                                    patch_res = await agent(
                                        prompt=build_patch_prompt(
                                            chs,
                                            issues,
                                            failing_repros,
                                            "\n".join(failure_logs_parts),
                                        ),
                                        schema=PATCH_RESULT_SCHEMA,
                                        role=f"Patch {label} r{round_idx}",
                                        type_name="self",
                                        workspace="inherit",
                                        model="flash",
                                    )
                                    log(f"[PATCHED] {label}: {patch_res.get('summary', '')}")
                                    _verify_readonly_baselines(
                                        baseline_hashes, f"Patch {label} r{round_idx}"
                                    )

                                    # H1 (R2-1 & R2-5): Verify Patcher did NOT add, modify, delete,
                                    # or replace any file/fixture/directory under TESTS_REPRO_DIR
                                    tampered_repros = _verify_and_restore_repro_snapshot(repro_snapshot)
                                    if tampered_repros:
                                        _restore_unit_files(chs, pre_patch_snapshot)
                                        log(
                                            f"[ERROR][TAMPER] Patcher modified read-only repro tree "
                                            f"for {label} round {round_idx}/{max_fix_rounds}: "
                                            f"{'; '.join(tampered_repros)} -> rolled back & rejected"
                                        )
                                        failure_logs_parts.append(
                                            f"=== Patch round {round_idx} TAMPER DETECTED (rolled back) ===\n"
                                            "Patcher modified read-only repro tree: "
                                            + "; ".join(tampered_repros)
                                        )
                                        continue

                                    patch_broke_reason = ""
                                    for c in chs:
                                        v_proc = run_cli(
                                            build_validate_cmd(
                                                c, python_bin, skill_scripts_dir=skill_scripts_dir
                                            ),
                                            check=False,
                                            timeout=cli_timeout,
                                        )
                                        if v_proc.returncode != 0:
                                            patch_broke_reason = (
                                                f"validate_enriched failed for ch{c:02d} "
                                                f"(rc={v_proc.returncode}):\n{v_proc.stdout}\n{v_proc.stderr}"
                                            )
                                            break

                                    if not patch_broke_reason:
                                        e_proc = run_cli(
                                            [
                                                python_bin,
                                                str(export_script),
                                                "--root-dir",
                                                str(ROOT_DIR),
                                                "--chapters",
                                                *[str(c) for c in chs],
                                            ],
                                            check=False,
                                            timeout=cli_timeout,
                                        )
                                        if e_proc.returncode != 0:
                                            patch_broke_reason = (
                                                f"export_output failed for {label} "
                                                f"(rc={e_proc.returncode}):\n{e_proc.stdout}\n{e_proc.stderr}"
                                            )

                                    if patch_broke_reason:
                                        _restore_unit_files(chs, pre_patch_snapshot)
                                        log(
                                            f"[ERROR] Patch round {round_idx}/{max_fix_rounds} for {label} "
                                            f"broke validation/export -> rolled back. {patch_broke_reason[:500]}"
                                        )
                                        failure_logs_parts.append(
                                            f"=== Patch round {round_idx} validation/export failure (rolled back) ===\n"
                                            f"{patch_broke_reason}"
                                        )
                                        continue

                                    # R2-2 & R2-3: Re-run ALL `initial_failing_repros` (catching
                                    # cross-round regressions) while guarding unit artifacts & repro tree
                                    still_failing: list[str] = []
                                    new_logs: list[str] = []
                                    post_exec_tamper_msgs: list[str] = []
                                    post_patch_snapshot = _snapshot_unit_files(chs)
                                    post_patch_fp = _fingerprint_unit_artifacts(chs)
                                    try:
                                        for rp in initial_failing_repros:
                                            re_path, re_err = _validate_repro_path(rp)
                                            if re_path is None:
                                                still_failing.append(rp)
                                                new_logs.append(
                                                    f"=== {rp} (re-check path invalid: {re_err}) ==="
                                                )
                                                continue
                                            re_proc = run_cli(
                                                [python_bin, str(re_path)],
                                                check=False,
                                                timeout=repro_timeout,
                                                env=_build_repro_env(),
                                            )
                                            post_unit_diff = _diff_unit_fingerprints(
                                                post_patch_fp, _fingerprint_unit_artifacts(chs)
                                            )
                                            post_repro_tampered = _verify_and_restore_repro_snapshot(
                                                repro_snapshot
                                            )
                                            if post_unit_diff or post_repro_tampered:
                                                if post_unit_diff:
                                                    _restore_unit_files(chs, post_patch_snapshot)
                                                reason_code = (
                                                    "MUTATED_UNIT_ARTIFACTS"
                                                    if post_unit_diff
                                                    else "MUTATED_REPRO_DIR"
                                                )
                                                invalid_repros.append((rp, reason_code))
                                                still_failing.append(rp)
                                                if post_unit_diff:
                                                    post_exec_tamper_msgs.append(
                                                        f"{rp} mutated unit artifacts: "
                                                        + "; ".join(post_unit_diff[:5])
                                                    )
                                                if post_repro_tampered:
                                                    post_exec_tamper_msgs.append(
                                                        f"{rp} mutated tests/repro: "
                                                        + "; ".join(post_repro_tampered[:5])
                                                    )
                                                continue
                                            if re_proc.returncode != 0:
                                                still_failing.append(rp)
                                                new_logs.append(
                                                    f"=== {rp} (rc={re_proc.returncode}) ===\n"
                                                    f"{re_proc.stdout}\n{re_proc.stderr}"
                                                )
                                    finally:
                                        _cleanup_unit_snapshot(post_patch_snapshot)

                                    _verify_readonly_baselines(
                                        baseline_hashes, f"Post-patch repro execution {label} r{round_idx}"
                                    )
                                    if post_exec_tamper_msgs:
                                        _restore_unit_files(chs, pre_patch_snapshot)
                                        log(
                                            f"[ERROR][TAMPER] Repro script(s) mutated workspace during "
                                            f"re-execution for {label} round {round_idx}/{max_fix_rounds}: "
                                            f"{'; '.join(post_exec_tamper_msgs)} -> rolled back & rejected"
                                        )
                                        failure_logs_parts.append(
                                            f"=== Patch round {round_idx} post-exec tamper (rolled back) ===\n"
                                            + "; ".join(post_exec_tamper_msgs)
                                        )
                                        continue

                                    failing_repros = still_failing
                                    failure_logs_parts = new_logs
                                    if not failing_repros:
                                        break

                                if not failing_repros:
                                    invalid_repro_set = {r for r, _ in invalid_repros}
                                    for rp in initial_failing_repros:
                                        if rp in invalid_repro_set:
                                            continue
                                        src_rp = valid_repro_paths.get(rp)
                                        if src_rp is not None and src_rp.is_file():
                                            dst_rp = _absorb_regression_repro(src_rp, run_label)
                                            absorbed_repros.append(
                                                str(dst_rp.relative_to(ROOT_DIR)).replace("\\", "/")
                                            )
                                    post_patch_repro_passed = True
                                    if invalid_repros:
                                        verdict = "REJECTED_INVALID_REPRO"
                                        log(
                                            f"[TRIAGE][INVALID_REPRO] {label}: Valid repro(s) now pass & "
                                            f"absorbed into tests/regression/, but {len(invalid_repros)} "
                                            f"invalid repro(s) remain ({invalid_repros}) -> REJECTED_INVALID_REPRO."
                                        )
                                    else:
                                        verdict = "APPROVED"
                                        log(
                                            f"[TRIAGE] {label}: All repros now pass (rc=0) -> "
                                            "APPROVED & absorbed into tests/regression/."
                                        )
                                else:
                                    _restore_unit_files(chs, initial_unit_snapshot)
                                    verdict = (
                                        "REJECTED_INVALID_REPRO" if invalid_repros else "REJECTED"
                                    )
                                    log(
                                        f"[TRIAGE] {label}: Repro(s) still failing after "
                                        f"{max_fix_rounds} round(s) -> rolled back unverified patch & "
                                        f"marked {verdict}: {failing_repros}"
                                    )
                        finally:
                            for rsnap in round_snapshots:
                                _cleanup_unit_snapshot(rsnap)
                            _cleanup_unit_snapshot(initial_unit_snapshot)

                _verify_readonly_baselines(baseline_hashes, f"Review unit {label}")

                unit_entries: dict[str, dict[str, Any]] = {}
                for c in chs:
                    rev_info: dict[str, Any] = {
                        "verdict": verdict,
                        "sampled_pass_count": sampled_pass_count,
                        "false_pass_count": initial_false_pass_count,
                        "initial_false_pass_count": initial_false_pass_count,
                        "review_unit_chapters": list(chs),
                        "report_path": report_path,
                    }
                    if post_patch_repro_passed:
                        rev_info["post_patch_repro_passed"] = True
                    review_by_ch[c] = rev_info
                    unit_entries[f"ch{c:02d}"] = build_chapter_state_entry(
                        c,
                        rev_info,
                        run_reviewer=True,
                        raw_sha256=raw_hashes.get(c),
                        taxonomy_sha256=curr_taxonomy_sha256,
                        shard_raw_hashes=shard_raw_hashes_by_ch.get(c),
                    )
                state = update_wave_state(
                    lambda s, entries=unit_entries: s.setdefault("chapters", {}).update(entries)
                )
                log(
                    f"[CHECKPOINT] Saved wave_state.json after review unit {label} -> verdict={verdict}"
                )

        _verify_readonly_baselines(baseline_hashes, "Phase 4-5 (Review & Patch)")
    elif run_reviewer and not validated_chapters:
        phase("Adversarial Review (Skipped)")
        log("[SKIP] No validated chapters available for adversarial review.")
    else:
        phase("Adversarial Review (Skipped)")
        log("run_reviewer=False -> skipping Pro adversarial review.")

    # ------------------------------------------------------------------
    # Phase 6: Persist State & Generate Wave Summary
    # ------------------------------------------------------------------
    phase("Summary & State")
    summary_rows: list[dict[str, Any]] = []
    merged_repros: list[str] = []

    def _finalize_wave_state(s: dict[str, Any]) -> None:
        nonlocal summary_rows, merged_repros
        rows: list[dict[str, Any]] = []
        chapters_map = s.setdefault("chapters", {})
        for ch in target_chapters:
            ch_key = f"ch{ch:02d}"
            if ch_key in chapters_map:
                ch_entry = chapters_map[ch_key]
            else:
                ch_entry = build_chapter_state_entry(
                    ch,
                    review_by_ch.get(ch, {}),
                    run_reviewer=run_reviewer,
                    raw_sha256=raw_hashes.get(ch),
                    taxonomy_sha256=curr_taxonomy_sha256,
                    shard_raw_hashes=shard_raw_hashes_by_ch.get(ch),
                )
                chapters_map[ch_key] = ch_entry
            rows.append(ch_entry)

        if mark_pilot:
            existing_pilot = {int(c) for c in s.get("pilot_completed", [])}
            newly_approved = {
                int(r["chapter"])
                for r in rows
                if r.get("status") == "approved"
            }
            if newly_approved:
                s["pilot_completed"] = sorted(existing_pilot | newly_approved)

        prev_repros = s.get("waves", {}).get(run_label, {}).get("absorbed_repros", [])
        merged: list[str] = []
        seen_repros: set[str] = set()
        for rp in [*prev_repros, *absorbed_repros]:
            if rp not in seen_repros:
                seen_repros.add(rp)
                merged.append(rp)

        s.setdefault("waves", {})[run_label] = {
            "chapters": target_chapters,
            "all_approved": all(r["status"] == "approved" for r in rows),
            "absorbed_repros": merged,
            "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        summary_rows = rows
        merged_repros = merged

    state = update_wave_state(_finalize_wave_state)

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    summary_md_path = REPORTS_DIR / f"{run_label}_summary.md"
    md_lines: list[str] = [
        f"# {run_label} 执行汇总报告",
        "",
        f"- **波次章节**: `{target_chapters}`（本轮处理: `{active_chapters}`）",
        f"- **总题数**: {sum(r['total'] for r in summary_rows)}",
        f"- **`pass` / `auto_fixed` / `flagged`**: "
        f"{sum(r['pass'] for r in summary_rows)} / {sum(r['auto_fixed'] for r in summary_rows)} / {sum(r['flagged'] for r in summary_rows)}",
        f"- **沉淀回归用例**: `{merged_repros}`",
    ]
    if failed_chapters:
        md_lines.append(f"- **失败章节**: `{sorted(failed_chapters)}`")
    md_lines.extend(
        [
            "",
            "| 章节 | 总题数 | pass | auto_fixed | flagged | Reviewer 结论 | False-Pass 漏网 |",
            "| :--- | ---: | ---: | ---: | ---: | :--- | ---: |",
        ]
    )
    for r in summary_rows:
        fp_val = r.get("false_pass_count", 0)
        unit_chs = r.get("review_unit_chapters") or []
        if len(unit_chs) > 1:
            unit_scope = f"ch{unit_chs[0]:02d}-ch{unit_chs[-1]:02d}"
            fp_disp = (
                f"{fp_val} (单元 {unit_scope}, 已修复)"
                if r.get("post_patch_repro_passed")
                else f"{fp_val} (单元 {unit_scope})"
            )
        else:
            fp_disp = f"{fp_val} (已修复)" if r.get("post_patch_repro_passed") else str(fp_val)
        md_lines.append(
            f"| ch{r['chapter']:02d} | {r['total']} | {r['pass']} | {r['auto_fixed']} | "
            f"{r['flagged']} | {r.get('verdict', r.get('status', '').upper())} | {fp_disp} |"
        )
    with summary_md_path.open("w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(md_lines) + "\n")

    log(f"Saved state -> {WAVE_STATE_PATH}")
    log(f"Saved summary -> {summary_md_path}")
    for line in md_lines[6:]:
        log(line)

    if failed_chapters:
        raise RuntimeError(
            f"Wave completed with {len(failed_chapters)} failed chapter(s): {sorted(failed_chapters)}"
        )


await main()
