#!/usr/bin/env python3
"""
Stage 2 Merger, Strict Schema/Taxonomy Validator & Audit Report Generator (`validate_enriched.py`).

Supports:
  - `--merge-shards`: merges `staging/enriched/shards/chXX_p*.jsonl` in `id` order
    into `staging/enriched/chXX_enriched.jsonl`, verifying 100% 1-to-1 ID alignment
    against `staging/chXX_raw.jsonl`.
  - Strict validation against `taxonomy.yaml`, audit rules, question purity, and
    on-disk `source_images`.
  - Automatic generation of `reports/chXX_ocr_fixes.md` and `reports/chXX_audit_report.md`
    upon validation pass.

Usage:
  python scripts/validate_enriched.py --chapter 1
  python scripts/validate_enriched.py --chapters 1 28 --merge-shards
  python scripts/validate_enriched.py --all --root-dir /path/to/book
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import uuid
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

SCRIPT_VERSION = "1.2.0"


def detect_default_root_dir() -> Path:
    """Prefer cwd if `staging/` or `taxonomy.yaml` exists there, else script grandparent."""
    cwd = Path.cwd()
    if (cwd / "staging").is_dir() or (cwd / "taxonomy.yaml").is_file():
        return cwd
    return Path(__file__).resolve().parent.parent


ROOT_DIR = detect_default_root_dir()
DEFAULT_STAGING_DIR = ROOT_DIR / "staging"
DEFAULT_REPORTS_DIR = ROOT_DIR / "reports"
DEFAULT_TAXONOMY_PATH = ROOT_DIR / "taxonomy.yaml"

REQUIRED_TOP_KEYS = {
    "id",
    "chapter",
    "chapter_title",
    "question",
    "source_images",
    "tags",
    "audit",
}
REQUIRED_TAG_KEYS = {
    "domain",
    "topic",
    "method",
    "difficulty",
    "visual",
    "format",
    "extra_tags",
}
ALLOWED_AUDIT_STATUSES = {"pass", "auto_fixed", "flagged"}
ALLOWED_VERIFIED_BY = {
    "vision_diagram_check",
    "solution_crosscheck",
    "python_calc",
    "symbol_set_check",
    "crop_check",
}
ID_RE = re.compile(r"^ch(\d{2})_(\d{3})\Z")
SHARD_FILE_RE = re.compile(r"^ch(\d{2})_p(\d+)\.jsonl\Z")
WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")

# Question purity checks
DETAILS_RE = re.compile(r"</?(?:details|summary)\b", re.IGNORECASE)
JIEXI_HEADING_RE = re.compile(r"#{1,6}\s*解析")
ANSWER_LEAK_RE = re.compile(
    r"答案\s*[:：](?!\s*(?:(?:\\?_){2,}|[（(]\s*[）)]|【\s*】|□+)(?:\s|[。，,.;；？?!！]|$))"
)
EXAMPLE_PREFIX_RE = re.compile(r"^\s*例\s*\d+")
IMG_MD_RE = re.compile(r"!\[[^\]]*\]\([^)]+\)")


@dataclass(frozen=True)
class TaxonomySpec:
    domains: set[str]
    topics_by_domain: dict[str, set[str]]
    all_topics: set[str]
    all_methods: set[str]
    difficulty_levels: set[int]
    visuals: set[str]
    formats: set[str]
    controlled_vocab: set[str]


def _collect_item_names(node: Any, out: set[str]) -> None:
    """Recursively extract item names from list-of-dicts, list-of-str, or nested dict groupings."""
    if isinstance(node, list):
        for item in node:
            if isinstance(item, dict) and isinstance(item.get("name"), str):
                out.add(item["name"])
            elif isinstance(item, str):
                out.add(item)
            else:
                _collect_item_names(item, out)
    elif isinstance(node, dict):
        if isinstance(node.get("name"), str):
            out.add(node["name"])
        else:
            for val in node.values():
                _collect_item_names(val, out)


def _validate_topic_chapters(node: Any, dom: Any) -> None:
    """Reject YAML float values in topic `chapters` lists (e.g. unquoted 4.10 -> 4.1)."""
    if isinstance(node, list):
        for item in node:
            _validate_topic_chapters(item, dom)
    elif isinstance(node, dict):
        if "chapters" in node:
            chapters_val = node["chapters"]
            if isinstance(chapters_val, float):
                raise ValueError(
                    f"Invalid float {chapters_val!r} in taxonomy.yaml topics[{dom!r}] chapters: "
                    f"quote section strings like '4.10' so YAML does not parse them as floats"
                )
            if isinstance(chapters_val, list):
                for c in chapters_val:
                    if isinstance(c, float):
                        raise ValueError(
                            f"Invalid float {c!r} in taxonomy.yaml topics[{dom!r}] chapters: "
                            f"quote section strings like '4.10' so YAML does not parse them as floats"
                        )
        for key, val in node.items():
            if key != "chapters" and isinstance(val, (list, dict)):
                _validate_topic_chapters(val, dom)


def _extract_named_set(items: list[Any], key_name: str, path: Path) -> set[str]:
    out: set[str] = set()
    for idx, item in enumerate(items):
        if isinstance(item, dict):
            name = item.get("name")
            if not isinstance(name, str) or not name.strip():
                raise ValueError(
                    f"Invalid taxonomy YAML in {path}: {key_name}[{idx}] missing non-empty string 'name'"
                )
            out.add(name)
        elif isinstance(item, str) and item.strip():
            out.add(item)
        else:
            raise ValueError(
                f"Invalid taxonomy YAML in {path}: {key_name}[{idx}] must be string or mapping with 'name'"
            )
    return out


def load_taxonomy(taxonomy_path: Path | None = None) -> TaxonomySpec:
    path = taxonomy_path or (detect_default_root_dir() / "taxonomy.yaml")
    with path.open("r", encoding="utf-8-sig") as f:
        data = yaml.safe_load(f)

    if not isinstance(data, dict):
        raise ValueError(f"Invalid taxonomy YAML in {path}: expected mapping")

    required_keys = ("domains", "topics", "methods", "difficulty", "visual", "format")
    missing_keys = [k for k in required_keys if k not in data]
    if missing_keys:
        raise ValueError(
            f"Invalid taxonomy YAML in {path}: missing required top-level key(s): {missing_keys}"
        )

    if not isinstance(data["domains"], list):
        raise ValueError(f"Invalid taxonomy YAML in {path}: 'domains' must be a list")
    if not isinstance(data["topics"], dict):
        raise ValueError(f"Invalid taxonomy YAML in {path}: 'topics' must be a mapping")
    if not isinstance(data["methods"], (list, dict)):
        raise ValueError(f"Invalid taxonomy YAML in {path}: 'methods' must be a list or mapping")
    if not isinstance(data["difficulty"], list):
        raise ValueError(f"Invalid taxonomy YAML in {path}: 'difficulty' must be a list")
    if not isinstance(data["visual"], list):
        raise ValueError(f"Invalid taxonomy YAML in {path}: 'visual' must be a list")
    if not isinstance(data["format"], list):
        raise ValueError(f"Invalid taxonomy YAML in {path}: 'format' must be a list")

    domains = _extract_named_set(data["domains"], "domains", path)
    topics_by_domain: dict[str, set[str]] = {}
    all_topics: set[str] = set()
    for dom, items in data["topics"].items():
        if not isinstance(dom, str) or not dom.strip():
            raise ValueError(
                f"Invalid taxonomy YAML in {path}: topics keys must be non-empty strings, got {dom!r}"
            )
        if not isinstance(items, (list, dict)):
            raise ValueError(
                f"Invalid taxonomy YAML in {path}: topics[{dom!r}] must be a list or mapping"
            )
        _validate_topic_chapters(items, dom)
        names: set[str] = set()
        _collect_item_names(items, names)
        topics_by_domain[dom] = names
        all_topics.update(names)

    all_methods: set[str] = set()
    _collect_item_names(data["methods"], all_methods)

    difficulty_levels: set[int] = set()
    difficulty_names: set[str] = set()
    for idx, item in enumerate(data["difficulty"]):
        if not isinstance(item, dict):
            raise ValueError(
                f"Invalid taxonomy YAML in {path}: difficulty[{idx}] must be a mapping with 'level' and 'name'"
            )
        level = item.get("level")
        name = item.get("name")
        if isinstance(level, bool) or not isinstance(level, (int, str)):
            raise ValueError(
                f"Invalid taxonomy YAML in {path}: difficulty[{idx}].level must be an integer, got {level!r}"
            )
        try:
            level_int = int(level)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"Invalid taxonomy YAML in {path}: difficulty[{idx}].level must be an integer, got {level!r}"
            ) from exc
        if not isinstance(name, str) or not name.strip():
            raise ValueError(
                f"Invalid taxonomy YAML in {path}: difficulty[{idx}] missing non-empty string 'name'"
            )
        difficulty_levels.add(level_int)
        difficulty_names.add(name)

    visuals = _extract_named_set(data["visual"], "visual", path)
    formats = _extract_named_set(data["format"], "format", path)

    controlled_vocab = (
        domains | all_topics | all_methods | visuals | formats | difficulty_names
    )
    return TaxonomySpec(
        domains=domains,
        topics_by_domain=topics_by_domain,
        all_topics=all_topics,
        all_methods=all_methods,
        difficulty_levels=difficulty_levels,
        visuals=visuals,
        formats=formats,
        controlled_vocab=controlled_vocab,
    )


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
                raise ValueError(f"{path}:{lineno}: invalid JSON: {exc}") from exc
            if not isinstance(rec, dict):
                raise ValueError(f"{path}:{lineno}: expected JSON object")
            records.append(rec)
    return records


def atomic_write_text(path: Path, text: str) -> None:
    """Atomically write UTF-8 text via a unique temp file in the same directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def validate_source_image_path(
    rel_path: str,
    root_dir: Path,
) -> tuple[Path | None, str | None]:
    """
    Validate that `rel_path` is a safe relative path whose resolved target stays
    strictly inside `root_dir.resolve()` (blocking absolute/UNC/drive paths,
    `..` traversal segments, and symlink escapes).
    """
    if not isinstance(rel_path, str) or not rel_path.strip():
        return None, "source_image path must be a non-empty relative string"
    if "\x00" in rel_path:
        return None, f"source_image path contains null byte: {rel_path!r}"

    stripped = rel_path.strip()
    p = Path(rel_path)
    if (
        os.path.isabs(rel_path)
        or os.path.isabs(stripped)
        or p.is_absolute()
        or bool(p.anchor)
        or bool(p.drive)
        or stripped.startswith(("/", "\\"))
        or bool(WINDOWS_DRIVE_RE.match(stripped))
    ):
        return None, f"source_image must be a relative path within root_dir: {rel_path}"

    if ".." in p.parts or any(
        part.strip() == ".." for part in rel_path.replace("\\", "/").split("/")
    ):
        return None, f"source_image path must not contain '..': {rel_path}"

    try:
        root_resolved = root_dir.resolve()
        img_resolved = (root_dir / p).resolve()
    except (OSError, ValueError) as exc:
        return None, f"source_image path cannot be resolved ({rel_path!r}): {exc}"

    if not img_resolved.is_relative_to(root_resolved):
        return None, f"source_image escapes root_dir: {rel_path}"
    if img_resolved == root_resolved:
        return None, f"source_image must point to a file inside root_dir: {rel_path}"

    return img_resolved, None


def find_chapter_shard_files(shards_dir: Path, chapter: int) -> list[Path]:
    """Return strictly matching `chXX_pN.jsonl` shard files sorted by `(int(N), name)`."""
    if not shards_dir.is_dir():
        return []
    matched: list[tuple[int, str, Path]] = []
    for p in shards_dir.iterdir():
        if not p.is_file():
            continue
        m = SHARD_FILE_RE.match(p.name)
        if m and int(m.group(1)) == chapter:
            matched.append((int(m.group(2)), p.name, p))
    matched.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in matched]


def load_merged_shards(
    chapter: int,
    staging_dir: Path,
) -> tuple[list[dict[str, Any]], bool]:
    """
    Read and merge `staging/enriched/shards/chXX_pN.jsonl` in memory in `id` order
    without writing to disk. Rejects missing/non-str/duplicate IDs and validates
    1-to-1 alignment with raw IDs if `staging/chXX_raw.jsonl` exists.

    Returns `(merged_records, True)` if shard files exist, or `([], False)` otherwise.
    """
    shards_dir = staging_dir / "enriched" / "shards"
    shard_files = find_chapter_shard_files(shards_dir, chapter)
    if shards_dir.is_dir():
        matched_names = {p.name for p in shard_files}
        stray_files = sorted(
            p.name
            for p in shards_dir.glob(f"ch{chapter:02d}_p*.jsonl")
            if p.is_file() and p.name not in matched_names
        )
        if stray_files:
            print(
                f"[WARN] ch{chapter:02d}: ignoring non-standard shard file(s) in {shards_dir}: {stray_files}",
                file=sys.stderr,
            )
    if not shard_files:
        return [], False

    merged: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    dup_ids: list[str] = []

    for shard_path in shard_files:
        for rec in load_jsonl(shard_path):
            rid = rec.get("id")
            if not isinstance(rid, str) or not rid:
                raise ValueError(f"Record missing string 'id' in shard {shard_path}")
            if rid in seen_ids:
                dup_ids.append(rid)
            seen_ids.add(rid)
            merged.append(rec)

    if dup_ids:
        raise ValueError(
            f"ch{chapter:02d}: duplicate IDs across shards: {sorted(set(dup_ids))}"
        )

    raw_path = staging_dir / f"ch{chapter:02d}_raw.jsonl"
    if raw_path.is_file():
        raw_ids = [r.get("id") for r in load_jsonl(raw_path)]
        _check_id_alignment(chapter, raw_ids, [r["id"] for r in merged])

    merged.sort(key=lambda r: r["id"])
    return merged, True


def merge_chapter_shards(
    chapter: int,
    staging_dir: Path,
) -> Path:
    """
    Merge `staging/enriched/shards/chXX_p*.jsonl` in `id` order into
    `staging/enriched/chXX_enriched.jsonl` if shard files exist.
    Rejects duplicate IDs across shards and validates 1-to-1 alignment with raw IDs.
    """
    enriched_dir = staging_dir / "enriched"
    target_path = enriched_dir / f"ch{chapter:02d}_enriched.jsonl"

    merged, has_shards = load_merged_shards(chapter, staging_dir)
    if not has_shards:
        return target_path

    jsonl_text = "".join(
        json.dumps(rec, ensure_ascii=False) + "\n" for rec in merged
    )
    atomic_write_text(target_path, jsonl_text)
    return target_path


def _check_id_alignment(
    chapter: int,
    raw_ids: list[Any],
    enriched_ids: list[Any],
) -> list[str]:
    errors: list[str] = []

    valid_raw_ids: list[str] = []
    invalid_raw_count = 0
    for rid in raw_ids:
        if isinstance(rid, str) and rid:
            valid_raw_ids.append(rid)
        else:
            invalid_raw_count += 1
    if invalid_raw_count:
        errors.append(
            f"ch{chapter:02d}: {invalid_raw_count} raw record(s) have missing or non-string id"
        )

    valid_enriched_ids: list[str] = []
    invalid_enriched_count = 0
    for rid in enriched_ids:
        if isinstance(rid, str) and rid:
            valid_enriched_ids.append(rid)
        else:
            invalid_enriched_count += 1
    if invalid_enriched_count:
        errors.append(
            f"ch{chapter:02d}: {invalid_enriched_count} enriched record(s) have missing or non-string id"
        )

    dup_enriched = [rid for rid, cnt in Counter(valid_enriched_ids).items() if cnt > 1]
    if dup_enriched:
        errors.append(
            f"ch{chapter:02d}: duplicate IDs in enriched records: {sorted(dup_enriched)}"
        )

    raw_set = set(valid_raw_ids)
    enr_set = set(valid_enriched_ids)
    missing = sorted(raw_set - enr_set)
    extra = sorted(enr_set - raw_set)
    if missing:
        errors.append(
            f"ch{chapter:02d}: missing {len(missing)} IDs vs raw: {missing[:10]}"
        )
    if extra:
        errors.append(
            f"ch{chapter:02d}: {len(extra)} unexpected extra IDs vs raw: {extra[:10]}"
        )
    if errors:
        raise ValueError("; ".join(errors))
    return errors


def validate_record(
    rec: dict[str, Any],
    chapter: int,
    spec: TaxonomySpec,
    root_dir: Path,
    raw_rec: dict[str, Any] | None = None,
) -> list[str]:
    errs: list[str] = []
    rid = rec.get("id", "<unknown>")

    missing_keys = REQUIRED_TOP_KEYS - set(rec.keys())
    if missing_keys:
        errs.append(f"{rid}: missing top-level keys {sorted(missing_keys)}")
        return errs

    # Basic top-level field checks
    id_val = rec["id"]
    if not isinstance(id_val, str):
        errs.append(f"{rid}: invalid id format")
    else:
        m = ID_RE.fullmatch(id_val)
        if not m:
            errs.append(f"{rid}: invalid id format")
        elif int(m.group(1)) != chapter:
            errs.append(f"{rid}: id chapter prefix does not match ch{chapter:02d}")

    if type(rec["chapter"]) is not int or rec["chapter"] != chapter:
        errs.append(f"{rid}: chapter must be int {chapter}, got {rec['chapter']!r}")

    if not isinstance(rec["chapter_title"], str) or not rec["chapter_title"].strip():
        errs.append(f"{rid}: chapter_title must be non-empty string")

    q = rec["question"]
    if not isinstance(q, str) or not q.strip():
        errs.append(f"{rid}: question must be non-empty string")
    else:
        if DETAILS_RE.search(q):
            errs.append(f"{rid}: question contains <details>/<summary> residue")
        if JIEXI_HEADING_RE.search(q):
            errs.append(f"{rid}: question contains '## 解析' residue")
        if ANSWER_LEAK_RE.search(q):
            errs.append(f"{rid}: question contains '答案:' residue")
        if EXAMPLE_PREFIX_RE.match(q):
            errs.append(f"{rid}: question starts with '例 N' prefix residue")
        if IMG_MD_RE.search(q):
            errs.append(f"{rid}: question contains markdown image link residue")

    src_imgs = rec["source_images"]
    if not isinstance(src_imgs, list) or not all(isinstance(p, str) for p in src_imgs):
        errs.append(f"{rid}: source_images must be list of strings")
        src_imgs_valid_list = False
    else:
        src_imgs_valid_list = True
        for rel_path in src_imgs:
            img_path, path_err = validate_source_image_path(rel_path, root_dir)
            if path_err is not None or img_path is None:
                errs.append(f"{rid}: {path_err}")
            elif not img_path.is_file():
                errs.append(f"{rid}: source_image missing on disk: {rel_path}")
            elif img_path.stat().st_size <= 0:
                errs.append(f"{rid}: source_image is empty (0 bytes): {rel_path}")

    # Tags validation
    tags = rec["tags"]
    if not isinstance(tags, dict):
        errs.append(f"{rid}: tags must be an object")
    else:
        missing_tag_keys = REQUIRED_TAG_KEYS - set(tags.keys())
        extra_tag_keys = set(tags.keys()) - REQUIRED_TAG_KEYS
        if missing_tag_keys:
            errs.append(f"{rid}: tags missing keys {sorted(missing_tag_keys)}")
        if extra_tag_keys:
            errs.append(f"{rid}: tags has unexpected keys {sorted(extra_tag_keys)}")

        domain = tags.get("domain")
        if not isinstance(domain, str) or domain not in spec.domains:
            errs.append(f"{rid}: invalid domain {domain!r}")
            domain_valid = False
        else:
            domain_valid = True

        topic = tags.get("topic")
        if (
            not isinstance(topic, list)
            or not (1 <= len(topic) <= 2)
            or not all(isinstance(t, str) for t in topic)
        ):
            errs.append(f"{rid}: topic must be list of 1..2 strings, got {topic!r}")
        else:
            if len(set(topic)) != len(topic):
                errs.append(f"{rid}: duplicate entries in topic {topic!r}")
            for t in topic:
                if t not in spec.all_topics:
                    errs.append(f"{rid}: uncontrolled topic {t!r}")
            if domain_valid and topic[0] not in spec.topics_by_domain.get(domain, set()):
                errs.append(
                    f"{rid}: primary topic {topic[0]!r} does not belong to domain {domain!r}"
                )

        method = tags.get("method")
        if (
            not isinstance(method, list)
            or not (1 <= len(method) <= 3)
            or not all(isinstance(m, str) for m in method)
        ):
            errs.append(f"{rid}: method must be list of 1..3 strings, got {method!r}")
        else:
            if len(set(method)) != len(method):
                errs.append(f"{rid}: duplicate entries in method {method!r}")
            for m in method:
                if m not in spec.all_methods:
                    errs.append(f"{rid}: uncontrolled method {m!r}")

        diff = tags.get("difficulty")
        if type(diff) is not int or diff not in spec.difficulty_levels:
            errs.append(
                f"{rid}: difficulty must be strict int in {sorted(spec.difficulty_levels)}, got {diff!r} ({type(diff).__name__})"
            )

        visual = tags.get("visual")
        if not isinstance(visual, str) or visual not in spec.visuals:
            errs.append(f"{rid}: invalid visual {visual!r}")
        elif src_imgs_valid_list:
            if len(src_imgs) > 0 and visual == "纯文字":
                errs.append(
                    f"{rid}: source_images is non-empty ({len(src_imgs)}), visual cannot be '纯文字'"
                )
            if len(src_imgs) == 0 and visual != "纯文字":
                errs.append(
                    f"{rid}: source_images is empty, visual must be '纯文字' (got {visual!r})"
                )

        fmt = tags.get("format")
        if not isinstance(fmt, str) or fmt not in spec.formats:
            errs.append(f"{rid}: invalid format {fmt!r}")

        extra_tags = tags.get("extra_tags")
        if (
            not isinstance(extra_tags, list)
            or len(extra_tags) > 2
            or not all(isinstance(et, str) for et in extra_tags)
        ):
            errs.append(
                f"{rid}: extra_tags must be list of 0..2 strings, got {extra_tags!r}"
            )
        else:
            if len(set(extra_tags)) != len(extra_tags):
                errs.append(f"{rid}: duplicate entries in extra_tags {extra_tags!r}")
            for et in extra_tags:
                if "#" in et:
                    errs.append(f"{rid}: extra_tag {et!r} must not contain '#'")
                if not (2 <= len(et) <= 8):
                    errs.append(
                        f"{rid}: extra_tag {et!r} length must be 2..8 chars (got {len(et)})"
                    )
                if et in spec.controlled_vocab:
                    errs.append(
                        f"{rid}: extra_tag {et!r} collides with controlled vocabulary"
                    )

    # Audit validation
    audit = rec["audit"]
    status: Any = None
    if not isinstance(audit, dict):
        errs.append(f"{rid}: audit must be an object")
    else:
        status = audit.get("status")
        if not isinstance(status, str) or status not in ALLOWED_AUDIT_STATUSES:
            errs.append(
                f"{rid}: audit.status must be one of {sorted(ALLOWED_AUDIT_STATUSES)}, got {status!r}"
            )

        solvable = audit.get("solvable")
        if type(solvable) is not bool:
            errs.append(
                f"{rid}: audit.solvable must be bool, got {solvable!r}"
            )

        verified_by = audit.get("verified_by")
        if (
            not isinstance(verified_by, list)
            or len(verified_by) == 0
            or not all(isinstance(v, str) for v in verified_by)
        ):
            errs.append(f"{rid}: audit.verified_by must be a non-empty list of strings")
        else:
            invalid_vb = set(verified_by) - ALLOWED_VERIFIED_BY
            if invalid_vb:
                errs.append(
                    f"{rid}: audit.verified_by has invalid entries {sorted(invalid_vb)}"
                )

        # Strict three-state audit linkage matrix (M1)
        ocr_fixed = audit.get("ocr_fixed")
        if status == "pass":
            if type(solvable) is bool and solvable is not True:
                errs.append(f"{rid}: pass requires audit.solvable === True")
            if not (ocr_fixed is None or ocr_fixed is False):
                errs.append(
                    f"{rid}: pass requires audit.ocr_fixed to be None or False, got {ocr_fixed!r}"
                )
            if audit.get("original_question") is not None:
                errs.append(f"{rid}: pass requires audit.original_question to be None")
            if audit.get("fix_reason") is not None:
                errs.append(f"{rid}: pass requires audit.fix_reason to be None")
            if audit.get("flag_reason") is not None:
                errs.append(f"{rid}: pass requires audit.flag_reason to be None")
        elif status == "auto_fixed":
            if type(solvable) is bool and solvable is not True:
                errs.append(f"{rid}: auto_fixed requires audit.solvable === True")
            if ocr_fixed is not True:
                errs.append(f"{rid}: auto_fixed requires audit.ocr_fixed === True")
            orig_q = audit.get("original_question")
            if not isinstance(orig_q, str) or not orig_q.strip():
                errs.append(f"{rid}: auto_fixed requires non-empty audit.original_question")
            elif isinstance(q, str) and orig_q == q:
                errs.append(
                    f"{rid}: auto_fixed requires audit.original_question != question"
                )
            fix_reason = audit.get("fix_reason")
            if not isinstance(fix_reason, str) or not fix_reason.strip():
                errs.append(f"{rid}: auto_fixed requires non-empty audit.fix_reason")
            if audit.get("flag_reason") is not None:
                errs.append(f"{rid}: auto_fixed requires audit.flag_reason to be None")
        elif status == "flagged":
            if type(solvable) is bool and solvable is not False:
                errs.append(f"{rid}: flagged requires audit.solvable === False")
            if not (ocr_fixed is None or ocr_fixed is False):
                errs.append(
                    f"{rid}: flagged requires audit.ocr_fixed to be None or False, got {ocr_fixed!r}"
                )
            if audit.get("original_question") is not None:
                errs.append(f"{rid}: flagged requires audit.original_question to be None")
            if audit.get("fix_reason") is not None:
                errs.append(f"{rid}: flagged requires audit.fix_reason to be None")
            flag_reason = audit.get("flag_reason")
            if not isinstance(flag_reason, str) or not flag_reason.strip():
                errs.append(f"{rid}: flagged requires non-empty audit.flag_reason")

    # Raw baseline reconciliation (H2)
    if raw_rec is not None:
        if "chapter" in raw_rec and rec["chapter"] != raw_rec["chapter"]:
            errs.append(
                f"{rid}: chapter {rec['chapter']!r} does not match raw chapter {raw_rec['chapter']!r}"
            )
        if "chapter_title" in raw_rec and rec["chapter_title"] != raw_rec["chapter_title"]:
            errs.append(
                f"{rid}: chapter_title {rec['chapter_title']!r} does not match raw chapter_title {raw_rec['chapter_title']!r}"
            )
        if (
            "source_images" in raw_rec
            and src_imgs_valid_list
            and rec["source_images"] != raw_rec["source_images"]
        ):
            errs.append(
                f"{rid}: source_images {rec['source_images']!r} does not match raw source_images {raw_rec['source_images']!r}"
            )
        if (
            "book_solution_hint" in raw_rec
            and "book_solution_hint" in rec
            and rec["book_solution_hint"] != raw_rec["book_solution_hint"]
        ):
            errs.append(f"{rid}: book_solution_hint does not match raw book_solution_hint")
        if (
            "question" in raw_rec
            and isinstance(raw_rec["question"], str)
            and isinstance(q, str)
            and isinstance(audit, dict)
            and isinstance(status, str)
        ):
            if status in {"pass", "flagged"} and q != raw_rec["question"]:
                errs.append(
                    f"{rid}: question modified vs raw under status {status!r}"
                )
            elif status == "auto_fixed":
                orig_q = audit.get("original_question")
                if isinstance(orig_q, str) and orig_q.strip() and orig_q != raw_rec["question"]:
                    errs.append(
                        f"{rid}: auto_fixed original_question does not match raw question"
                    )

    return errs


def validate_chapter(
    chapter: int,
    staging_dir: Path,
    spec: TaxonomySpec,
    root_dir: Path,
    merge_shards: bool = False,
) -> tuple[list[dict[str, Any]], list[str]]:
    if not 1 <= chapter <= 99:
        return [], [f"Invalid chapter number: {chapter} (expected 1..99)"]

    enriched_path = staging_dir / "enriched" / f"ch{chapter:02d}_enriched.jsonl"
    has_shards = False

    if merge_shards:
        records, has_shards = load_merged_shards(chapter, staging_dir)
        if not has_shards:
            if not enriched_path.is_file():
                return [], [f"ch{chapter:02d}: missing enriched file {enriched_path}"]
            records = load_jsonl(enriched_path)
    else:
        if not enriched_path.is_file():
            return [], [f"ch{chapter:02d}: missing enriched file {enriched_path}"]
        records = load_jsonl(enriched_path)

    errors: list[str] = []

    raw_path = staging_dir / f"ch{chapter:02d}_raw.jsonl"
    raw_by_id: dict[str, dict[str, Any]] = {}
    if raw_path.is_file():
        raw_records = load_jsonl(raw_path)
        raw_ids = [r.get("id") for r in raw_records]
        for r in raw_records:
            rid = r.get("id")
            if isinstance(rid, str) and rid:
                raw_by_id[rid] = r
        enr_ids = [r.get("id") for r in records]
        try:
            _check_id_alignment(chapter, raw_ids, enr_ids)
        except ValueError as exc:
            errors.append(str(exc))
    else:
        valid_enr_ids: list[str] = []
        invalid_enr_count = 0
        for r in records:
            rid = r.get("id")
            if isinstance(rid, str) and rid:
                valid_enr_ids.append(rid)
            else:
                invalid_enr_count += 1
        if invalid_enr_count:
            errors.append(
                f"ch{chapter:02d}: {invalid_enr_count} enriched record(s) have missing or non-string id"
            )
        dups = [rid for rid, cnt in Counter(valid_enr_ids).items() if cnt > 1]
        if dups:
            errors.append(f"ch{chapter:02d}: duplicate IDs {sorted(dups)}")

    for idx, rec in enumerate(records, start=1):
        rec_id = rec.get("id") if isinstance(rec, dict) else None
        raw_rec = raw_by_id.get(rec_id) if isinstance(rec_id, str) else None
        try:
            errors.extend(
                validate_record(rec, chapter, spec, root_dir, raw_rec=raw_rec)
            )
        except Exception as exc:
            label = rec_id if isinstance(rec_id, str) and rec_id else f"record #{idx}"
            errors.append(f"{label}: unexpected validation error: {exc}")

    if merge_shards and has_shards and not errors:
        jsonl_text = "".join(
            json.dumps(rec, ensure_ascii=False) + "\n" for rec in records
        )
        atomic_write_text(enriched_path, jsonl_text)

    return records, errors


def generate_reports(
    chapter: int,
    records: list[dict[str, Any]],
    reports_dir: Path,
) -> tuple[Path, Path]:
    reports_dir.mkdir(parents=True, exist_ok=True)
    chapter_title = records[0].get("chapter_title", f"第{chapter}章") if records else f"第{chapter}章"

    # 1. chXX_ocr_fixes.md
    fixes = [r for r in records if r["audit"]["status"] == "auto_fixed"]
    ocr_fixes_path = reports_dir / f"ch{chapter:02d}_ocr_fixes.md"
    lines_fix: list[str] = [
        f"# 第 {chapter:02d} 章 OCR 自动修正记录（{chapter_title}）",
        "",
        f"- **本章总题数**: {len(records)}",
        f"- **自动修正题数 (`auto_fixed`)**: {len(fixes)}",
        "",
    ]
    if not fixes:
        lines_fix.append("本章所有题目均未触发 OCR 自动修正（0 条 `auto_fixed` 记录）。")
    else:
        for rec in fixes:
            audit = rec["audit"]
            verified_str = ", ".join(audit["verified_by"])
            lines_fix.extend([
                f"## {rec['id']}",
                "",
                f"- **修改依据 (`fix_reason`)**: {audit['fix_reason']}",
                f"- **核验方式 (`verified_by`)**: `{verified_str}`",
                "",
                "**修改前原文 (`original_question`)**:",
                "",
                f"> {audit['original_question']}",
                "",
                "**修改后文本 (`question`)**:",
                "",
                f"> {rec['question']}",
                "",
            ])
    atomic_write_text(ocr_fixes_path, "\n".join(lines_fix) + "\n")

    # 2. chXX_audit_report.md
    status_counts = Counter(r["audit"]["status"] for r in records)
    domain_counts = Counter(r["tags"]["domain"] for r in records)
    topic_counts = Counter(t for r in records for t in r["tags"]["topic"])
    method_counts = Counter(m for r in records for m in r["tags"]["method"])
    diff_counts = Counter(r["tags"]["difficulty"] for r in records)
    visual_counts = Counter(r["tags"]["visual"] for r in records)
    format_counts = Counter(r["tags"]["format"] for r in records)
    flagged = [r for r in records if r["audit"]["status"] == "flagged"]

    audit_report_path = reports_dir / f"ch{chapter:02d}_audit_report.md"
    lines_rep: list[str] = [
        f"# 第 {chapter:02d} 章 阶段 2 校验与审核报告（{chapter_title}）",
        "",
        "## 1. 审核状态分布",
        "",
        f"- **总题数**: {len(records)}",
        f"- **`pass`**: {status_counts.get('pass', 0)}",
        f"- **`auto_fixed`**: {status_counts.get('auto_fixed', 0)}",
        f"- **`flagged`**: {status_counts.get('flagged', 0)}",
        "",
        "## 2. 标签分布统计",
        "",
        "### 主板块 (`domain`)",
        *(f"- {k}: {v}" for k, v in domain_counts.most_common()),
        "",
        "### 专题 (`topic`)",
        *(f"- {k}: {v}" for k, v in topic_counts.most_common()),
        "",
        "### 解题方法 (`method`)",
        *(f"- {k}: {v}" for k, v in method_counts.most_common()),
        "",
        "### 难度 (`difficulty`)",
        *(f"- 难度 {k}: {v}" for k, v in sorted(diff_counts.items())),
        "",
        "### 视觉类型 (`visual`)",
        *(f"- {k}: {v}" for k, v in visual_counts.most_common()),
        "",
        "### 题型 (`format`)",
        *(f"- {k}: {v}" for k, v in format_counts.most_common()),
        "",
        "## 3. 人工复核清单 (`flagged` 题目详情)",
        "",
    ]
    if not flagged:
        lines_rep.append("本章无 `flagged` 题目。")
    else:
        for rec in flagged:
            q_summary = rec["question"].replace("\n", " ")
            if len(q_summary) > 120:
                q_summary = q_summary[:120] + "..."
            lines_rep.extend([
                f"### {rec['id']}",
                "",
                f"- **标记原因 (`flag_reason`)**: {rec['audit']['flag_reason']}",
                f"- **可解性 (`solvable`)**: `{rec['audit']['solvable']}`",
                f"- **核验方式 (`verified_by`)**: `{', '.join(rec['audit']['verified_by'])}`",
                f"- **原题摘要**: {q_summary}",
                "",
            ])

    lines_rep.extend([
        "## 4. 自动修正索引 (`auto_fixed`)",
        "",
    ])
    if not fixes:
        lines_rep.append("本章无 `auto_fixed` 题目。")
    else:
        for rec in fixes:
            lines_rep.append(f"- `{rec['id']}`: {rec['audit']['fix_reason']}")

    atomic_write_text(audit_report_path, "\n".join(lines_rep) + "\n")
    return ocr_fixes_path, audit_report_path


def _cleanup_stale_reports(chapter: int, reports_dir: Path) -> None:
    """Remove stale per-chapter report files when validation fails."""
    for filename in (
        f"ch{chapter:02d}_ocr_fixes.md",
        f"ch{chapter:02d}_audit_report.md",
    ):
        (reports_dir / filename).unlink(missing_ok=True)


def discover_enriched_chapters(staging_dir: Path, include_shards: bool = False) -> list[int]:
    """Scan `staging/enriched/` (and optionally `shards/`) for chapter numbers 1..99."""
    found: set[int] = set()
    enr_dir = staging_dir / "enriched"
    if enr_dir.is_dir():
        for p in enr_dir.glob("ch[0-9][0-9]_enriched.jsonl"):
            ch = int(p.name[2:4])
            if 1 <= ch <= 99:
                found.add(ch)
    if include_shards and (enr_dir / "shards").is_dir():
        for p in (enr_dir / "shards").iterdir():
            if not p.is_file():
                continue
            m = SHARD_FILE_RE.match(p.name)
            if m:
                ch = int(m.group(1))
                if 1 <= ch <= 99:
                    found.add(ch)
    return sorted(found)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Merge shards, validate Stage 2 enriched JSONL, and generate audit reports."
    )
    parser.add_argument("--chapter", type=int, help="Single chapter number to validate.")
    parser.add_argument(
        "--chapters", nargs="+", type=int, help="List of chapter numbers to validate."
    )
    parser.add_argument(
        "--all", action="store_true", help="Validate all chapters found in staging/enriched."
    )
    parser.add_argument(
        "--merge-shards",
        action="store_true",
        help="Merge staging/enriched/shards/chXX_p*.jsonl before validation.",
    )
    parser.add_argument(
        "--root-dir",
        type=Path,
        default=None,
        help="Project root directory (default: cwd if staging/ or taxonomy.yaml exists).",
    )
    parser.add_argument("--staging-dir", type=Path, default=None)
    parser.add_argument("--reports-dir", type=Path, default=None)
    parser.add_argument("--taxonomy", type=Path, default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    args = parse_args(argv)
    root_dir: Path = args.root_dir or detect_default_root_dir()
    staging_dir: Path = args.staging_dir or (root_dir / "staging")
    reports_dir: Path = args.reports_dir or (root_dir / "reports")
    taxonomy_path: Path = args.taxonomy or (root_dir / "taxonomy.yaml")

    chapters: list[int] = []
    if args.chapter is not None:
        chapters.append(args.chapter)
    if args.chapters:
        chapters.extend(args.chapters)
    if args.all or not chapters:
        chapters = discover_enriched_chapters(staging_dir, include_shards=args.merge_shards)

    chapters = sorted(set(chapters))
    if not chapters:
        print(f"[ERROR] No enriched chapters found in {staging_dir / 'enriched'}", file=sys.stderr)
        return 1

    try:
        spec = load_taxonomy(taxonomy_path)
    except Exception as exc:
        print(f"[ERROR] Failed to load taxonomy {taxonomy_path}: {exc}", file=sys.stderr)
        return 1

    all_errors: list[str] = []
    for ch in chapters:
        if not 1 <= ch <= 99:
            all_errors.append(f"Invalid chapter number: {ch} (expected 1..99)")
            continue
        try:
            records, errors = validate_chapter(
                ch,
                staging_dir=staging_dir,
                spec=spec,
                root_dir=root_dir,
                merge_shards=args.merge_shards,
            )
        except Exception as exc:
            _cleanup_stale_reports(ch, reports_dir)
            all_errors.append(f"ch{ch:02d}: {exc}")
            continue

        if errors:
            _cleanup_stale_reports(ch, reports_dir)
            all_errors.extend(errors)
            continue

        fixes_md, audit_md = generate_reports(ch, records, reports_dir)
        print(
            f"[PASS] ch{ch:02d}: {len(records)} records validated -> "
            f"{fixes_md.name}, {audit_md.name}"
        )

    if all_errors:
        print(f"[FAILED] {len(all_errors)} validation error(s):", file=sys.stderr)
        for err in all_errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
