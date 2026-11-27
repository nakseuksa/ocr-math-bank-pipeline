#!/usr/bin/env python3
"""
Stage 3 Export & Rendering Script (`export_output.py`).

Reads validated `staging/enriched/chXX_enriched.jsonl` and splits records by `audit.status`:
  1. `pass` / `auto_fixed` -> `output/chXX_<章节净短名>/` (pure delivery fields only):
     - `images/chXX_NNN_1.<ext>`, ...
     - `problems.jsonl` (keys: id, chapter, question, images, tags)
     - `md/chXX_NNN.md` (YAML frontmatter + pure question + relative image links)
  2. `flagged` -> quarantined into `flagged/chXX_<章节净短名>/` (only created if >= 1 flagged):
     - `images/chXX_NNN_1.<ext>`, ...
     - `problems.jsonl` (keys: id, chapter, question, images, tags, flag_reason)
     - `md/chXX_NNN.md` (YAML frontmatter with flagged/flag_reason + warning blockquote + question + images)

Usage:
  python scripts/export_output.py --chapters 1 28
  python scripts/export_output.py --all --root-dir /path/to/book
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any

import yaml

SCRIPT_VERSION = "1.2.0"

# Allow importing sibling validate_enriched when invoked as script or module
SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from validate_enriched import (  # noqa: E402
    detect_default_root_dir,
    discover_enriched_chapters,
    find_chapter_shard_files,
    load_jsonl,
    load_merged_shards,
    load_taxonomy,
    merge_chapter_shards,
    validate_chapter,
    validate_source_image_path,
)

ROOT_DIR = detect_default_root_dir()
CHAPTER_PREFIX_RE = re.compile(r"^\s*第\s*[一二三四五六七八九十百零0-9]+\s*章\s*")
PART_PREFIX_IN_TITLE_RE = re.compile(r"第.*?篇")
ORDINAL_PREFIX_TAGS = ("五式", "之首", "之二", "之三", "之四", "之五")
ILLEGAL_FILENAME_RE = re.compile(r"[\\/:*?\"<>|\s()（）“”‘’'\"、，,。.：:；;！!？?—\-]+")


def sanitize_chapter_short_name(chapter_title: str, chapter: int) -> str:
    """
    Derive clean short chapter directory suffix from `chapter_title`.
    When `——` is present, takes the right-hand part if the prefix is an ordinal/part
    marker (e.g. `之首`..`之五`, `五式`, `第X篇`), otherwise takes the left-hand part.
    """
    name = CHAPTER_PREFIX_RE.sub("", chapter_title or "").strip()
    if "——" in name:
        before, after = name.split("——", 1)
        if after.strip() and (
            any(tag in before for tag in ORDINAL_PREFIX_TAGS)
            or PART_PREFIX_IN_TITLE_RE.search(before)
        ):
            name = after.strip()
        elif before.strip():
            name = before.strip()
    cleaned = ILLEGAL_FILENAME_RE.sub("", name)
    if not cleaned:
        return f"ch{chapter:02d}"
    return cleaned[:32]


def render_question_markdown(
    rec: dict[str, Any],
    md_rel_images: list[str],
    *,
    flagged: bool = False,
    flag_reason: str | None = None,
) -> str:
    tags = rec["tags"]
    frontmatter: dict[str, Any] = {
        "id": rec["id"],
        "chapter": rec["chapter"],
        "domain": tags["domain"],
        "topic": tags["topic"],
        "method": tags["method"],
        "difficulty": tags["difficulty"],
        "visual": tags["visual"],
        "format": tags["format"],
        "extra_tags": tags["extra_tags"],
    }
    if flagged:
        frontmatter["flagged"] = True
        frontmatter["flag_reason"] = flag_reason or ""
    frontmatter["images"] = md_rel_images

    fm_yaml = yaml.safe_dump(
        frontmatter,
        allow_unicode=True,
        sort_keys=False,
        default_flow_style=False,
    ).strip()

    parts = [
        "---",
        fm_yaml,
        "---",
        "",
    ]
    if flagged:
        reason_line = " ".join((flag_reason or "").splitlines()).strip()
        parts.append(f"> ⚠️ 隔离原因（flagged）：{reason_line}")
        parts.append("")
    parts.append(rec["question"].strip())

    if md_rel_images:
        parts.append("")
        for img_ref in md_rel_images:
            parts.append(f"![]({img_ref})")
            parts.append("")
        return "\n".join(parts)
    return "\n".join(parts) + "\n"


def _write_chapter_bundle(
    target_dir: Path,
    records: list[dict[str, Any]],
    root_dir: Path,
    *,
    is_flagged: bool,
) -> None:
    images_dir = target_dir / "images"
    md_dir = target_dir / "md"
    images_dir.mkdir(parents=True, exist_ok=True)
    md_dir.mkdir(parents=True, exist_ok=True)

    problems_lines: list[str] = []
    for rec in records:
        qid = rec["id"]
        jsonl_images: list[str] = []
        md_images: list[str] = []

        for idx, src_rel in enumerate(rec["source_images"], start=1):
            src_file, path_err = validate_source_image_path(src_rel, root_dir)
            if path_err is not None or src_file is None:
                raise ValueError(
                    f"{qid}: invalid source_image ({src_rel!r}): {path_err}"
                )
            if not src_file.is_file():
                raise FileNotFoundError(
                    f"{qid}: missing source_image on disk: {src_rel}"
                )
            ext = src_file.suffix or ".jpg"
            dest_name = f"{qid}_{idx}{ext}"
            shutil.copy2(src_file, images_dir / dest_name)
            jsonl_images.append(f"images/{dest_name}")
            md_images.append(f"../images/{dest_name}")

        clean_question = rec["question"].strip()
        delivered: dict[str, Any] = {
            "id": qid,
            "chapter": rec["chapter"],
            "question": clean_question,
            "images": jsonl_images,
            "tags": rec["tags"],
        }
        flag_reason: str | None = None
        if is_flagged:
            flag_reason = rec["audit"]["flag_reason"]
            delivered["flag_reason"] = flag_reason

        problems_lines.append(json.dumps(delivered, ensure_ascii=False))

        md_content = render_question_markdown(
            rec,
            md_images,
            flagged=is_flagged,
            flag_reason=flag_reason,
        )
        with (md_dir / f"{qid}.md").open("w", encoding="utf-8", newline="\n") as f:
            f.write(md_content)

    jsonl_text = ("\n".join(problems_lines) + "\n") if problems_lines else ""
    with (target_dir / "problems.jsonl").open("w", encoding="utf-8", newline="\n") as f:
        f.write(jsonl_text)


def _find_existing_chapter_dirs(base_dir: Path, chapter: int) -> list[Path]:
    """Return existing `chXX_*` directories inside `base_dir` (never hidden `.tmp_*`/`.bak_*`)."""
    if not base_dir.is_dir():
        return []
    prefix = f"ch{chapter:02d}_"
    return sorted(
        entry
        for entry in base_dir.iterdir()
        if entry.is_dir() and entry.name.startswith(prefix)
    )


def _remove_stale_chapter_dirs(base_dir: Path, chapter: int) -> None:
    for entry in _find_existing_chapter_dirs(base_dir, chapter):
        shutil.rmtree(entry)


def _recover_interrupted_export(base_dir: Path, chapter: int) -> None:
    """
    Clean leftover `.tmp_chXX_*` dirs and recover/clean `.bak_chXX_*` dirs
    left behind if a prior export was killed mid-Phase B.
    """
    if not base_dir.is_dir():
        return

    tmp_prefix = f".tmp_ch{chapter:02d}_"
    bak_prefix = f".bak_ch{chapter:02d}_"

    for entry in sorted(base_dir.iterdir()):
        if entry.is_dir() and entry.name.startswith(tmp_prefix):
            try:
                shutil.rmtree(entry)
            except OSError as exc:
                print(
                    f"[WARN] ch{chapter:02d}: failed to remove leftover temp dir {entry}: {exc}",
                    file=sys.stderr,
                )

    bak_dirs = [
        entry
        for entry in base_dir.iterdir()
        if entry.is_dir() and entry.name.startswith(bak_prefix)
    ]
    if not bak_dirs:
        return

    bak_dirs.sort(key=lambda p: (p.stat().st_mtime_ns, p.name), reverse=True)
    existing_dirs = _find_existing_chapter_dirs(base_dir, chapter)
    if existing_dirs:
        for bak in bak_dirs:
            try:
                shutil.rmtree(bak)
            except OSError as exc:
                print(
                    f"[WARN] ch{chapter:02d}: failed to remove obsolete backup dir {bak}: {exc}",
                    file=sys.stderr,
                )
        return

    newest_bak = bak_dirs[0]
    marker = f"__ch{chapter:02d}_"
    if marker in newest_bak.name:
        existing_name = newest_bak.name.split("__", 1)[1]
        if (
            existing_name.startswith(f"ch{chapter:02d}_")
            and "/" not in existing_name
            and "\\" not in existing_name
            and ".." not in Path(existing_name).parts
        ):
            target_name = existing_name
        else:
            target_name = f"ch{chapter:02d}_recovered"
    else:
        target_name = f"ch{chapter:02d}_recovered"

    target = base_dir / target_name
    os.replace(newest_bak, target)
    print(
        f"[RECOVER] ch{chapter:02d}: restored interrupted export backup {newest_bak.name} -> {target}",
        file=sys.stderr,
    )

    for old_bak in bak_dirs[1:]:
        try:
            shutil.rmtree(old_bak)
        except OSError as exc:
            print(
                f"[WARN] ch{chapter:02d}: failed to remove older backup dir {old_bak}: {exc}",
                file=sys.stderr,
            )


def export_chapter_split(
    chapter: int,
    root_dir: Path,
    staging_dir: Path,
    output_dir: Path,
    flagged_dir: Path,
    taxonomy_path: Path,
    skip_validate: bool = False,
    merge_shards: bool = False,
) -> dict[str, Any] | None:
    if type(chapter) is not int or not (1 <= chapter <= 99):
        raise ValueError(f"Invalid chapter number: {chapter!r} (expected int 1..99)")

    _recover_interrupted_export(output_dir, chapter)
    _recover_interrupted_export(flagged_dir, chapter)

    enriched_path = staging_dir / "enriched" / f"ch{chapter:02d}_enriched.jsonl"
    shards_dir = staging_dir / "enriched" / "shards"
    shard_files = find_chapter_shard_files(shards_dir, chapter)

    if not skip_validate:
        if not merge_shards and shard_files:
            if not enriched_path.is_file():
                raise ValueError(
                    f"ch{chapter:02d}: shard file(s) exist without {enriched_path.name}; "
                    f"run validate_enriched.py --chapters {chapter} --merge-shards first "
                    f"or pass --merge-shards"
                )
            enriched_mtime_ns = enriched_path.stat().st_mtime_ns
            newer_shards = [
                p.name
                for p in shard_files
                if p.stat().st_mtime_ns > enriched_mtime_ns
            ]
            if newer_shards:
                raise ValueError(
                    f"ch{chapter:02d}: shard file(s) {newer_shards} are newer than "
                    f"{enriched_path.name}; run validate_enriched.py --chapters {chapter} "
                    f"--merge-shards first or pass --merge-shards"
                )
            try:
                shard_records, _ = load_merged_shards(chapter, staging_dir)
            except Exception as exc:
                raise ValueError(
                    f"ch{chapter:02d}: merged file {enriched_path.name} is out of sync with "
                    f"shard file(s): {exc}; run validate_enriched.py --chapters {chapter} "
                    f"--merge-shards first or pass --merge-shards"
                ) from exc
            enriched_records = load_jsonl(enriched_path)
            if shard_records != enriched_records:
                raise ValueError(
                    f"ch{chapter:02d}: merged file {enriched_path.name} is out of sync with "
                    f"shard file(s); run validate_enriched.py --chapters {chapter} "
                    f"--merge-shards first or pass --merge-shards"
                )

        if not enriched_path.is_file() and not (merge_shards and shard_files):
            raise FileNotFoundError(f"Missing enriched file: {enriched_path}")

        spec = load_taxonomy(taxonomy_path)
        records, errors = validate_chapter(
            chapter,
            staging_dir=staging_dir,
            spec=spec,
            root_dir=root_dir,
            merge_shards=merge_shards,
        )
        if errors:
            raise ValueError(
                f"ch{chapter:02d} failed validation before export:\n  "
                + "\n  ".join(errors)
            )
    else:
        if merge_shards and shard_files:
            enriched_path = merge_chapter_shards(chapter, staging_dir)
        if not enriched_path.is_file():
            raise FileNotFoundError(f"Missing enriched file: {enriched_path}")
        records = load_jsonl(enriched_path)

    if not records:
        _remove_stale_chapter_dirs(output_dir, chapter)
        _remove_stale_chapter_dirs(flagged_dir, chapter)
        return None

    short_name = sanitize_chapter_short_name(records[0]["chapter_title"], chapter)
    ch_out_dir = output_dir / f"ch{chapter:02d}_{short_name}"
    ch_flag_dir = flagged_dir / f"ch{chapter:02d}_{short_name}"

    clean_records = [
        r for r in records if r["audit"]["status"] in {"pass", "auto_fixed"}
    ]
    flagged_records = [
        r for r in records if r["audit"]["status"] == "flagged"
    ]

    # Phase A: Build complete bundles inside hidden staging dirs on the same filesystem
    token = f"{os.getpid()}_{uuid.uuid4().hex[:8]}"
    output_dir.mkdir(parents=True, exist_ok=True)
    tmp_out_dir = output_dir / f".tmp_ch{chapter:02d}_{token}"
    tmp_flag_dir: Path | None = None
    if flagged_records:
        flagged_dir.mkdir(parents=True, exist_ok=True)
        tmp_flag_dir = flagged_dir / f".tmp_ch{chapter:02d}_{token}"

    try:
        _write_chapter_bundle(tmp_out_dir, clean_records, root_dir, is_flagged=False)
        if tmp_flag_dir is not None:
            _write_chapter_bundle(
                tmp_flag_dir, flagged_records, root_dir, is_flagged=True
            )
    except BaseException:
        shutil.rmtree(tmp_out_dir, ignore_errors=True)
        if tmp_flag_dir is not None:
            shutil.rmtree(tmp_flag_dir, ignore_errors=True)
        raise

    # Phase B: Atomically swap existing chapter dirs -> backups and promote staged dirs
    backups: list[tuple[Path, Path]] = []
    promoted: list[Path] = []
    try:
        bak_idx = 0
        for base_dir in (output_dir, flagged_dir):
            for existing in _find_existing_chapter_dirs(base_dir, chapter):
                bak_path = (
                    base_dir / f".bak_ch{chapter:02d}_{token}_{bak_idx}__{existing.name}"
                )
                bak_idx += 1
                os.replace(existing, bak_path)
                backups.append((existing, bak_path))

        os.replace(tmp_out_dir, ch_out_dir)
        promoted.append(ch_out_dir)

        exported_flag_dir: Path | None = None
        if tmp_flag_dir is not None:
            os.replace(tmp_flag_dir, ch_flag_dir)
            promoted.append(ch_flag_dir)
            exported_flag_dir = ch_flag_dir
    except BaseException:
        for p_dir in reversed(promoted):
            shutil.rmtree(p_dir, ignore_errors=True)
        if tmp_out_dir.exists():
            shutil.rmtree(tmp_out_dir, ignore_errors=True)
        if tmp_flag_dir is not None and tmp_flag_dir.exists():
            shutil.rmtree(tmp_flag_dir, ignore_errors=True)
        for orig_path, bak_path in reversed(backups):
            if bak_path.exists() and not orig_path.exists():
                try:
                    os.replace(bak_path, orig_path)
                except OSError:
                    pass
        raise

    for _, bak_path in backups:
        try:
            shutil.rmtree(bak_path)
        except OSError as exc:
            print(
                f"[WARN] ch{chapter:02d}: failed to remove backup dir {bak_path}: {exc}",
                file=sys.stderr,
            )

    return {
        "output_dir": ch_out_dir,
        "flagged_dir": exported_flag_dir,
        "clean_count": len(clean_records),
        "flagged_count": len(flagged_records),
    }


def export_chapter(
    chapter: int,
    root_dir: Path,
    staging_dir: Path,
    output_dir: Path,
    taxonomy_path: Path,
    skip_validate: bool = False,
    flagged_dir: Path | None = None,
    merge_shards: bool = False,
) -> Path | None:
    resolved_flagged = flagged_dir if flagged_dir is not None else (root_dir / "flagged")
    res = export_chapter_split(
        chapter=chapter,
        root_dir=root_dir,
        staging_dir=staging_dir,
        output_dir=output_dir,
        flagged_dir=resolved_flagged,
        taxonomy_path=taxonomy_path,
        skip_validate=skip_validate,
        merge_shards=merge_shards,
    )
    return res["output_dir"] if res is not None else None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export validated Stage 2 enriched chapters to self-contained Stage 3 output & flagged."
    )
    parser.add_argument("--chapters", nargs="+", type=int, help="Chapter numbers to export.")
    parser.add_argument(
        "--all", action="store_true", help="Export all chapters present in staging/enriched."
    )
    parser.add_argument(
        "--merge-shards",
        action="store_true",
        help="Merge staging/enriched/shards/chXX_p*.jsonl before validation and export.",
    )
    parser.add_argument(
        "--root-dir",
        type=Path,
        default=None,
        help="Project root directory (default: cwd if staging/ or taxonomy.yaml exists).",
    )
    parser.add_argument("--staging-dir", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--flagged-dir", type=Path, default=None)
    parser.add_argument("--taxonomy", type=Path, default=None)
    parser.add_argument("--skip-validate", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    args = parse_args(argv)
    root_dir: Path = args.root_dir or detect_default_root_dir()
    staging_dir: Path = args.staging_dir or (root_dir / "staging")
    output_dir: Path = args.output_dir or (root_dir / "output")
    flagged_dir: Path = args.flagged_dir or (root_dir / "flagged")
    taxonomy_path: Path = args.taxonomy or (root_dir / "taxonomy.yaml")

    if args.all:
        chapters = discover_enriched_chapters(
            staging_dir, include_shards=args.merge_shards
        )
    elif args.chapters:
        chapters = sorted(set(args.chapters))
    else:
        print("[ERROR] Specify --chapters or --all", file=sys.stderr)
        return 1

    if not chapters:
        print("[ERROR] No enriched chapters found to export.", file=sys.stderr)
        return 1

    failed: list[tuple[int, str]] = []
    for ch in chapters:
        if not 1 <= ch <= 99:
            msg = f"Invalid chapter number: {ch} (expected 1..99)"
            failed.append((ch, msg))
            print(f"[ERROR] ch{ch}: {msg}", file=sys.stderr)
            continue
        try:
            res = export_chapter_split(
                ch,
                root_dir=root_dir,
                staging_dir=staging_dir,
                output_dir=output_dir,
                flagged_dir=flagged_dir,
                taxonomy_path=taxonomy_path,
                skip_validate=args.skip_validate,
                merge_shards=args.merge_shards,
            )
        except Exception as exc:
            failed.append((ch, str(exc)))
            print(f"[ERROR] ch{ch:02d}: {exc}", file=sys.stderr)
            continue

        if res is None:
            print(f"[SKIP] ch{ch:02d}: 0 questions")
        else:
            flag_info = (
                f", flagged={res['flagged_count']} -> {res['flagged_dir']}"
                if res["flagged_count"] > 0
                else ", flagged=0"
            )
            print(
                f"[EXPORTED] ch{ch:02d} -> {res['output_dir']} "
                f"(clean={res['clean_count']}{flag_info})"
            )
            if res["clean_count"] == 0 and res["flagged_count"] > 0:
                print(
                    f"[WARN] ch{ch:02d}: all {res['flagged_count']} question(s) were flagged; "
                    f"{res['output_dir'] / 'problems.jsonl'} has 0 lines."
                )

    if failed:
        print(
            f"[FAILED] {len(failed)} chapter(s) failed to export:",
            file=sys.stderr,
        )
        for ch, reason in failed:
            label = f"ch{ch:02d}" if 1 <= ch <= 99 else f"ch{ch}"
            print(f"  - {label}: {reason}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
