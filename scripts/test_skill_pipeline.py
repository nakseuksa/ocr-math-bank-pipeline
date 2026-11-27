#!/usr/bin/env python3
"""
Closed-loop Unit, Regression & Integration Test Suite for `ocr-math-bank-pipeline` Skill Assets.

All tests execute inside `tempfile.TemporaryDirectory()` and never modify the skill
directory or any user project workspace.

Run with:
  PYTHONDONTWRITEBYTECODE=1 python scripts/test_skill_pipeline.py -v
"""

from __future__ import annotations

import ast
import asyncio
import concurrent.futures
import contextlib
import copy
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import typing
import unittest
from pathlib import Path
from typing import Any, Callable
from unittest import mock

import yaml

SKILL_ROOT = Path(__file__).resolve().parent.parent
SKILL_SCRIPTS = SKILL_ROOT / "scripts"
SKILL_RESOURCES = SKILL_ROOT / "resources"
SKILL_EXAMPLES = SKILL_ROOT / "examples"

for _p in (SKILL_SCRIPTS, SKILL_EXAMPLES):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import export_output  # noqa: E402
import extract_raw_reference  # noqa: E402
import init_project  # noqa: E402
import precheck_geometry_symbols  # noqa: E402
import validate_enriched  # noqa: E402

TAXONOMY_TEMPLATE = SKILL_RESOURCES / "taxonomy_template.yaml"


def write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def make_raw_record(
    *,
    qid: str,
    chapter: int,
    chapter_title: str = "第五十五章 测试高章号几何综合",
    question: str = "如图，在△ABC中，求面积。",
    source_images: list[str] | None = None,
    book_solution_hint: str = "参考解析",
    ocr_precheck_flags: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "id": qid,
        "chapter": chapter,
        "chapter_title": chapter_title,
        "question": question,
        "source_images": [] if source_images is None else list(source_images),
        "book_solution_hint": book_solution_hint,
        "ocr_precheck_flags": [] if ocr_precheck_flags is None else list(ocr_precheck_flags),
    }


def make_enriched_record(
    *,
    qid: str,
    chapter: int,
    chapter_title: str = "第五十五章 测试高章号几何综合",
    question: str = "如图，在△ABC中，求面积。",
    source_images: list[str] | None = None,
    book_solution_hint: str = "参考解析",
    status: str = "pass",
    solvable: bool | None = None,
    domain: str = "几何",
    topic: list[str] | None = None,
    method: list[str] | None = None,
    difficulty: int = 2,
    visual: str = "几何图形",
    fmt: str = "解答题",
    extra_tags: list[str] | None = None,
    original_question: str | None = None,
    fix_reason: str | None = None,
    flag_reason: str | None = None,
    verified_by: list[str] | None = None,
) -> dict[str, Any]:
    imgs = [] if source_images is None else list(source_images)
    if not imgs and visual == "几何图形":
        visual = "纯文字"
    resolved_solvable = (status != "flagged") if solvable is None else solvable
    audit: dict[str, Any] = {
        "status": status,
        "solvable": resolved_solvable,
        "verified_by": verified_by if verified_by is not None else ["solution_crosscheck", "python_calc"],
    }
    if status == "auto_fixed":
        audit["ocr_fixed"] = True
        audit["original_question"] = (
            original_question if original_question is not None else (question + " (OCR误识)")
        )
        audit["fix_reason"] = fix_reason if fix_reason is not None else "修正OCR错字"
    elif status == "flagged":
        audit["flag_reason"] = flag_reason if flag_reason is not None else "配图缺失需人工复核"

    return {
        "id": qid,
        "chapter": chapter,
        "chapter_title": chapter_title,
        "question": question,
        "source_images": imgs,
        "book_solution_hint": book_solution_hint,
        "tags": {
            "domain": domain,
            "topic": list(topic) if topic is not None else ["三角形比例与等积模型"],
            "method": list(method) if method is not None else ["割补平移与等积变形"],
            "difficulty": difficulty,
            "visual": visual,
            "format": fmt,
            "extra_tags": list(extra_tags) if extra_tags is not None else [],
        },
        "audit": audit,
    }


def make_clean_enriched_from_raw(raw: dict[str, Any]) -> dict[str, Any]:
    imgs = list(raw.get("source_images") or [])
    return make_enriched_record(
        qid=raw["id"],
        chapter=raw["chapter"],
        chapter_title=raw["chapter_title"],
        question=raw["question"],
        source_images=imgs,
        book_solution_hint=raw.get("book_solution_hint", "参考解析"),
        status="pass",
        solvable=True,
        visual="几何图形" if imgs else "纯文字",
    )


_COMPILED_WAVE_WORKFLOW_CODE: Any = None


def load_wave_workflow_module(
    tmp_root: Path,
    *,
    args_override: dict[str, Any] | None = None,
    log_sink: list[str] | None = None,
    phase_sink: list[str] | None = None,
    agent_fn: Callable[..., Any] | None = None,
    parallel_fn: Callable[..., Any] | None = None,
    pipeline_fn: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """
    Parse `scripts/wave_workflow.py` using `ast.PyCF_ALLOW_TOP_LEVEL_AWAIT`, strip
    the trailing top-level `await main()`, and exec definitions in an isolated namespace.
    """
    global _COMPILED_WAVE_WORKFLOW_CODE
    if _COMPILED_WAVE_WORKFLOW_CODE is None:
        wf_path = SKILL_SCRIPTS / "wave_workflow.py"
        source = wf_path.read_text(encoding="utf-8")
        # Syntax-check the entire file including top-level await
        compile(source, str(wf_path), "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)

        tree = ast.parse(source, filename=str(wf_path))
        # Drop final top-level `await main()` expression so helper functions can be unit-tested
        filtered_body = [
            node
            for node in tree.body
            if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Await))
        ]
        mod_without_await = ast.Module(body=filtered_body, type_ignores=tree.type_ignores)
        ast.fix_missing_locations(mod_without_await)
        _COMPILED_WAVE_WORKFLOW_CODE = compile(mod_without_await, str(wf_path), "exec")
    code = _COMPILED_WAVE_WORKFLOW_CODE

    async def _default_parallel(items: list[Any], fn: Callable[[Any], Any]) -> list[Any]:
        return list(await asyncio.gather(*(fn(it) for it in items)))

    async def _default_pipeline(items: list[Any], fn: Callable[[Any], Any]) -> list[Any]:
        results: list[Any] = []
        for it in items:
            results.append(await fn(it))
        return results

    ns: dict[str, Any] = {
        "WORKSPACES": [str(tmp_root)],
        "args": dict(args_override) if args_override is not None else {},
        "log": (lambda msg: log_sink.append(str(msg))) if log_sink is not None else (lambda msg: None),
        "phase": (lambda name: phase_sink.append(str(name))) if phase_sink is not None else (lambda name: None),
        "parallel": parallel_fn if parallel_fn is not None else _default_parallel,
        "pipeline": pipeline_fn if pipeline_fn is not None else _default_pipeline,
    }
    if agent_fn is not None:
        ns["agent"] = agent_fn
    exec(code, ns)
    return ns


def setup_workflow_workspace(
    root: Path,
    chapters_raw: dict[int, list[dict[str, Any]]],
    *,
    empty_chapters: list[int] | None = None,
    images: list[str] | None = None,
) -> None:
    """Create a self-contained temp workspace with taxonomy.yaml, raw JSONLs, and optional images."""
    (root / "staging").mkdir(parents=True, exist_ok=True)
    (root / "taxonomy.yaml").write_text(
        TAXONOMY_TEMPLATE.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    for img_rel in images or []:
        img_path = root / img_rel
        img_path.parent.mkdir(parents=True, exist_ok=True)
        img_path.write_bytes(b"fake-image-bytes")
    for ch, recs in chapters_raw.items():
        write_jsonl(root / "staging" / f"ch{ch:02d}_raw.jsonl", recs)
    for ch in empty_chapters or []:
        (root / "staging" / f"ch{ch:02d}_raw.jsonl").write_text("", encoding="utf-8")


def _extract_enrich_meta_from_prompt(prompt: str) -> tuple[int, str, str, list[str]]:
    m_out = re.search(r"`(staging/enriched/[^`]+\.jsonl)`", prompt)
    assert m_out is not None, f"Could not find output_rel in prompt:\n{prompt[:400]}"
    out_rel = m_out.group(1)
    m_ids = re.search(r"完整 ID 列表：`(\[.*?\])`", prompt)
    assert m_ids is not None, f"Could not find expected_ids in prompt:\n{prompt[:400]}"
    expected_ids: list[str] = json.loads(m_ids.group(1))
    m_ch = re.search(r"第 (\d+) 章分片 `([^`]+)`", prompt)
    assert m_ch is not None, f"Could not find chapter/shard in prompt:\n{prompt[:400]}"
    return int(m_ch.group(1)), m_ch.group(2), out_rel, expected_ids


def write_default_enriched_for_prompt(root: Path, prompt: str) -> dict[str, Any]:
    """Helper for mock Enricher agents: reads chXX_raw.jsonl and writes valid enriched records."""
    ch, shard_label, out_rel, expected_ids = _extract_enrich_meta_from_prompt(prompt)
    raw_recs = validate_enriched.load_jsonl(root / "staging" / f"ch{ch:02d}_raw.jsonl")
    raw_by_id = {r["id"]: r for r in raw_recs}
    out_recs = [make_clean_enriched_from_raw(raw_by_id[qid]) for qid in expected_ids]
    write_jsonl(root / out_rel, out_recs)
    return {
        "chapter": ch,
        "shard": shard_label,
        "output_path": out_rel,
        "count": len(out_recs),
        "pass_count": len(out_recs),
        "auto_fixed_count": 0,
        "flagged_count": 0,
        "auto_fixed_ids": [],
        "flagged_ids": [],
    }


# =============================================================================
# Baseline Suites (7 preserved & upgraded tests)
# =============================================================================


class TestInitProject(unittest.TestCase):
    def test_scaffold_templates_and_plan_waves(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "MyNewBook"
            with contextlib.redirect_stdout(io.StringIO()):
                rc = init_project.main(
                    [
                        "--root",
                        str(root),
                        "--book-name",
                        "测试新奥数题典",
                        "--copy-scripts",
                        "--copy-taxonomy",
                        "--copy-runbook",
                    ]
                )
            self.assertEqual(rc, 0)

            for rel in (
                "staging/enriched/shards",
                "staging/symbol_audit",
                "scripts",
                "reports",
                "tests/repro",
                "tests/regression",
                ".agents/teamwork/wave_reviews",
            ):
                self.assertTrue((root / rel).is_dir(), f"Missing dir {rel}")

            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["book_name"], "测试新奥数题典")
            self.assertEqual(state["pilot_completed"], [])
            self.assertEqual(state["empty_chapters"], [])
            self.assertEqual(state["chapters"], {})

            for sname in (
                "precheck_geometry_symbols.py",
                "validate_enriched.py",
                "export_output.py",
                "wave_workflow.py",
            ):
                self.assertTrue((root / "scripts" / sname).is_file())

            self.assertTrue((root / "taxonomy.yaml").is_file())
            runbook = (root / "PIPELINE_RUNBOOK.md").read_text(encoding="utf-8")
            self.assertIn("测试新奥数题典", runbook)
            self.assertNotIn("{{BOOK_NAME}}", runbook)
            self.assertNotIn("{{WORKSPACE_ROOT}}", runbook)

            # Create mock raw chapters: ch01 (pilot), ch02 (empty), ch03..ch05
            write_jsonl(root / "staging/ch01_raw.jsonl", [{"id": "ch01_001", "source_images": []}])
            (root / "staging/ch02_raw.jsonl").write_text("", encoding="utf-8")
            write_jsonl(
                root / "staging/ch03_raw.jsonl",
                [{"id": f"ch03_{i:03d}", "source_images": ["a.jpg", "b.jpg"]} for i in range(1, 5)],
            )  # 4 Qs + 8 imgs -> weight 8.0
            write_jsonl(
                root / "staging/ch04_raw.jsonl",
                [{"id": f"ch04_{i:03d}", "source_images": []} for i in range(1, 6)],
            )  # 5 Qs -> weight 5.0
            write_jsonl(
                root / "staging/ch05_raw.jsonl",
                [{"id": f"ch05_{i:03d}", "source_images": []} for i in range(1, 6)],
            )  # 5 Qs -> weight 5.0

            with contextlib.redirect_stdout(io.StringIO()):
                rc_plan = init_project.main(
                    [
                        "--root",
                        str(root),
                        "--book-name",
                        "测试新奥数题典",
                        "--plan-waves",
                        "--wave-target-qs",
                        "10",
                        "--exclude-chapters",
                        "1",
                    ]
                )
            self.assertEqual(rc_plan, 0)
            waves_data = json.loads((root / "staging/waves.json").read_text(encoding="utf-8"))
            self.assertEqual(waves_data["empty_chapters"], [2])
            self.assertEqual(waves_data["excluded_chapters"], [1])
            # ch03 (w=8) fits wave 1, ch04 (w=5) pushes >10 -> wave 2 gets [4, 5] (w=10)
            self.assertEqual(waves_data["waves"], {"1": [3], "2": [4, 5]})


class TestPrecheckGeometrySymbols(unittest.TestCase):
    def test_auto_discover_and_root_dir_beyond_40(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            staging = root / "staging"
            write_jsonl(
                staging / "ch55_raw.jsonl",
                [
                    {
                        "id": "ch55_001",
                        "chapter": 55,
                        "chapter_title": "第五十五章 扩展几何",
                        "question": "如图，在△ABE中，①比②大3。",
                        "book_solution_hint": "在△ABF中，①比③大3。",
                    }
                ],
            )
            with contextlib.redirect_stdout(io.StringIO()):
                rc = precheck_geometry_symbols.main(["--root-dir", str(root)])
            self.assertEqual(rc, 0)
            audit_file = staging / "symbol_audit" / "ch55_symbol_audit.json"
            self.assertTrue(audit_file.is_file())
            payload = json.loads(audit_file.read_text(encoding="utf-8"))
            self.assertEqual(payload["chapter"], 55)
            self.assertEqual(payload["suspect_ids"], ["ch55_001"])
            self.assertIn("NEAR_MISS_COMBO", payload["records"][0]["suspect_reasons"])
            self.assertIn("CIRCLED_NUMBER_MISMATCH", payload["records"][0]["suspect_reasons"])


class TestValidateEnriched(unittest.TestCase):
    def test_taxonomy_template_counts_and_ch55_merge_validate(self) -> None:
        spec = validate_enriched.load_taxonomy(TAXONOMY_TEMPLATE)
        self.assertEqual(len(spec.domains), 7)
        self.assertEqual(len(spec.all_topics), 57)
        self.assertEqual(len(spec.all_methods), 44)
        self.assertEqual(spec.difficulty_levels, {1, 2, 3, 4})
        self.assertEqual(len(spec.visuals), 5)
        self.assertEqual(len(spec.formats), 5)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "img55.jpg").write_bytes(b"fake-image")
            raw1 = make_raw_record(
                qid="ch55_001",
                chapter=55,
                question="如图，求三角形面积。 (OCR误识)",
                source_images=["img55.jpg"],
            )
            raw2 = make_raw_record(
                qid="ch55_002",
                chapter=55,
                question="图缺失。",
                source_images=[],
            )
            write_jsonl(root / "staging/ch55_raw.jsonl", [raw1, raw2])
            r1 = make_enriched_record(
                qid="ch55_001",
                chapter=55,
                question="如图，求三角形面积。",
                source_images=["img55.jpg"],
                status="auto_fixed",
                original_question=raw1["question"],
                visual="几何图形",
            )
            r2 = make_enriched_record(
                qid="ch55_002",
                chapter=55,
                question="图缺失。",
                source_images=[],
                status="flagged",
                solvable=False,
                visual="纯文字",
            )
            write_jsonl(root / "staging/enriched/shards/ch55_p2.jsonl", [r2])
            write_jsonl(root / "staging/enriched/shards/ch55_p1.jsonl", [r1])

            with contextlib.redirect_stdout(io.StringIO()):
                rc = validate_enriched.main(
                    [
                        "--all",
                        "--merge-shards",
                        "--root-dir",
                        str(root),
                        "--taxonomy",
                        str(TAXONOMY_TEMPLATE),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertTrue((root / "staging/enriched/ch55_enriched.jsonl").is_file())
            self.assertTrue((root / "reports/ch55_ocr_fixes.md").is_file())
            self.assertTrue((root / "reports/ch55_audit_report.md").is_file())

    def test_load_taxonomy_supports_flat_and_custom_method_groups(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            flat_tax = {
                "domains": [{"name": "代数"}],
                "topics": {"代数": [{"name": "一元二次方程"}]},
                "methods": [{"name": "配方法"}, {"name": "因式分解"}],
                "difficulty": [{"level": 1, "name": "1-基础"}],
                "visual": [{"name": "纯文字"}],
                "format": [{"name": "解答题"}],
            }
            p = Path(tmp) / "flat.yaml"
            p.write_text(yaml.safe_dump(flat_tax, allow_unicode=True), encoding="utf-8")
            spec = validate_enriched.load_taxonomy(p)
            self.assertEqual(spec.all_methods, {"配方法", "因式分解"})


class TestExportOutput(unittest.TestCase):
    def test_split_images_ghost_cleanup_and_short_name(self) -> None:
        self.assertEqual(
            export_output.sanitize_chapter_short_name("第一章 “五式”之首——计算基础", 1),
            "计算基础",
        )
        self.assertEqual(
            export_output.sanitize_chapter_short_name("第三章 第二篇——函数与导数", 3),
            "函数与导数",
        )
        self.assertEqual(
            export_output.sanitize_chapter_short_name("第三十六章 组合计数——管中窥计数", 36),
            "组合计数",
        )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "img1.jpg").write_bytes(b"img-data")
            (root / "img2.png").write_bytes(b"img-data-2")
            raw1 = make_raw_record(
                qid="ch55_001",
                chapter=55,
                chapter_title="第五十五章 第一篇——高章测试",
                question="如图，求面积。",
                source_images=["img1.jpg"],
            )
            raw2 = make_raw_record(
                qid="ch55_002",
                chapter=55,
                chapter_title="第五十五章 第一篇——高章测试",
                question="图有矛盾。",
                source_images=["img2.png"],
            )
            write_jsonl(root / "staging/ch55_raw.jsonl", [raw1, raw2])
            r1 = make_enriched_record(
                qid="ch55_001",
                chapter=55,
                chapter_title="第五十五章 第一篇——高章测试",
                question="如图，求面积。",
                source_images=["img1.jpg"],
                status="pass",
                visual="几何图形",
            )
            r2 = make_enriched_record(
                qid="ch55_002",
                chapter=55,
                chapter_title="第五十五章 第一篇——高章测试",
                question="图有矛盾。",
                source_images=["img2.png"],
                status="flagged",
                solvable=False,
                visual="几何图形",
            )
            write_jsonl(root / "staging/enriched/ch55_enriched.jsonl", [r1, r2])

            # Pre-seed stale directory to verify ghost cleanup
            stale_dir = root / "output/ch55_旧目录"
            stale_dir.mkdir(parents=True)
            (stale_dir / "ghost.txt").write_text("stale", encoding="utf-8")

            with contextlib.redirect_stdout(io.StringIO()):
                rc = export_output.main(
                    ["--all", "--root-dir", str(root), "--taxonomy", str(TAXONOMY_TEMPLATE)]
                )
            self.assertEqual(rc, 0)
            self.assertFalse(stale_dir.exists())

            out_dir = root / "output/ch55_高章测试"
            flg_dir = root / "flagged/ch55_高章测试"
            self.assertTrue((out_dir / "images/ch55_001_1.jpg").is_file())
            self.assertFalse((out_dir / "md/ch55_002.md").exists())
            self.assertTrue((flg_dir / "images/ch55_002_1.png").is_file())
            self.assertTrue((flg_dir / "md/ch55_002.md").is_file())

            # Now flip r2 to pass -> flagged dir must not exist at all
            r2["audit"] = {
                "status": "pass",
                "solvable": True,
                "verified_by": ["vision_diagram_check"],
            }
            write_jsonl(root / "staging/enriched/ch55_enriched.jsonl", [r1, r2])
            with contextlib.redirect_stdout(io.StringIO()):
                rc2 = export_output.main(
                    ["--chapters", "55", "--root-dir", str(root), "--taxonomy", str(TAXONOMY_TEMPLATE)]
                )
            self.assertEqual(rc2, 0)
            self.assertFalse(flg_dir.exists())


class TestWaveWorkflow(unittest.TestCase):
    def test_ast_and_static_dehardcoding_guarantees(self) -> None:
        wf_path = SKILL_SCRIPTS / "wave_workflow.py"
        src = wf_path.read_text(encoding="utf-8")

        # 1. AST compile check with top-level await support
        compile(src, str(wf_path), "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)

        # 2. No book-specific hardcoding or top-level yaml import
        self.assertNotIn("明心", src)
        self.assertNotIn("五式", src)
        self.assertIsNone(re.search(r"pilot_completed.*28", src))

        tree = ast.parse(src, filename=str(wf_path))
        for stmt in tree.body:
            if isinstance(stmt, ast.Import):
                for alias in stmt.names:
                    self.assertNotEqual(alias.name, "yaml", "Top-level import yaml is forbidden")
            elif isinstance(stmt, ast.ImportFrom):
                self.assertNotEqual(stmt.module, "yaml", "Top-level from yaml import is forbidden")

        # 3. Structural AST verification (not bypassable by comments)
        funcs_by_name = {
            node.name: node
            for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        self.assertIn("save_wave_state", funcs_by_name)
        has_os_replace = any(
            isinstance(n, ast.Call)
            and isinstance(n.func, ast.Attribute)
            and isinstance(n.func.value, ast.Name)
            and n.func.value.id == "os"
            and n.func.attr == "replace"
            for n in ast.walk(funcs_by_name["save_wave_state"])
        )
        self.assertTrue(has_os_replace, "save_wave_state must call os.replace")

        has_utf8_env = any(
            isinstance(n, ast.Constant) and n.value == "PYTHONUTF8"
            for n in ast.walk(funcs_by_name["run_cli"])
        )
        self.assertTrue(has_utf8_env, "run_cli must set PYTHONUTF8")

        has_root_dir_flag = any(
            isinstance(n, ast.Constant) and n.value == "--root-dir"
            for n in ast.walk(funcs_by_name["build_validate_cmd"])
        )
        self.assertTrue(has_root_dir_flag, "build_validate_cmd must pass --root-dir")

        has_ensure_ascii = any(
            isinstance(n, ast.Constant) and isinstance(n.value, str) and "ensure_ascii=True" in n.value
            for n in ast.walk(funcs_by_name["_load_taxonomy_yaml"])
        )
        self.assertTrue(has_ensure_ascii, "_load_taxonomy_yaml fallback must enforce ensure_ascii=True")

        has_review_conc = any(
            isinstance(n, ast.Constant) and n.value == "review_concurrency"
            for n in ast.walk(funcs_by_name["main"])
        )
        self.assertTrue(has_review_conc, "main must support review_concurrency")

    def test_dynamic_waves_missing_hints_and_resolve_script(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ns = load_wave_workflow_module(root)

            # Setup staging with empty ch02 and non-empty ch01 (no hint), ch03 (with imgs)
            staging = root / "staging"
            write_jsonl(
                staging / "ch01_raw.jsonl",
                [
                    {
                        "id": "ch01_001",
                        "book_solution_hint": "",
                        "ocr_precheck_flags": ["MISSING_SOLUTION_HINT"],
                        "source_images": [],
                    },
                    {
                        "id": "ch01_002",
                        "book_solution_hint": "有解析",
                        "ocr_precheck_flags": [],
                        "source_images": ["a.jpg", "b.jpg"],
                    },
                ],
            )
            (staging / "ch02_raw.jsonl").write_text("", encoding="utf-8")
            write_jsonl(
                staging / "ch03_raw.jsonl",
                [{"id": f"ch03_{i:03d}", "source_images": []} for i in range(1, 5)],
            )

            self.assertEqual(ns["detect_empty_chapters"](staging), [2])

            waves, empty = ns["plan_balanced_waves"](staging, target_wave_weight=3.5)
            self.assertEqual(empty, [2])
            # ch01 has 2 Qs + 2 imgs * 0.5 = weight 3.0 -> wave 1; ch03 weight 4.0 -> wave 2
            self.assertEqual(waves, {1: [1], 2: [3]})

            # Test waves.json compatibility (nested list, flat list, and object format)
            w_nested = staging / "waves_nested.json"
            w_nested.write_text(json.dumps({"waves": {"1": [1, 3]}}), encoding="utf-8")
            self.assertEqual(ns["load_waves_from_file"](w_nested), {1: [1, 3]})
            w_flat = staging / "waves_flat.json"
            w_flat.write_text(json.dumps({"1": [1], "2": [3]}), encoding="utf-8")
            self.assertEqual(ns["load_waves_from_file"](w_flat), {1: [1], 2: [3]})
            w_obj = staging / "waves_obj.json"
            w_obj.write_text(
                json.dumps(
                    {
                        "waves": {
                            "1": {"chapters": [1, 2], "total_questions": 20},
                            "2": {"chapters": [3], "total_questions": 15},
                        }
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(ns["load_waves_from_file"](w_obj), {1: [1, 2], 2: [3]})

            # Test dynamic missing hint detection in enrich & review prompts
            raw_ch1 = ns["load_jsonl"](staging / "ch01_raw.jsonl")
            missing = ns["find_missing_hint_ids"](raw_ch1)
            self.assertEqual(missing, ["ch01_001"])

            enrich_prompt = ns["build_enrich_prompt"](
                {
                    "chapter": 1,
                    "shard_label": "ch01_full",
                    "output_rel": "staging/enriched/ch01_enriched.jsonl",
                    "expected_ids": ["ch01_001", "ch01_002"],
                    "suspect_slice": [],
                    "missing_hint_ids": missing,
                },
                "TAXONOMY_SUMMARY",
            )
            self.assertIn("ch01_001", enrich_prompt)
            self.assertIn("无参考答案", enrich_prompt)

            review_prompt = ns["build_review_prompt"](
                [1],
                ".agents/teamwork/wave_reviews/wave_1_review_ch01.md",
                missing_hint_by_ch={1: missing},
            )
            self.assertIn("ch01_001", review_prompt)
            self.assertIn("MISSING_SOLUTION_HINT", review_prompt)

            # Test resolve_script fallback to skill scripts dir
            resolved = ns["resolve_script"](
                "validate_enriched.py", skill_scripts_dir=SKILL_SCRIPTS, root_dir=root
            )
            self.assertEqual(resolved, SKILL_SCRIPTS / "validate_enriched.py")

            # Test build_taxonomy_summary with template and flat methods
            summary_tpl = ns["build_taxonomy_summary"](
                sys.executable, TAXONOMY_TEMPLATE
            )
            self.assertIn("通用数学思想", summary_tpl)
            self.assertIn("专项解题模型与技巧", summary_tpl)

            flat_tax_path = root / "flat_taxonomy.yaml"
            flat_tax_path.write_text(
                yaml.safe_dump(
                    {
                        "domains": [{"name": "代数"}],
                        "topics": {"代数": [{"name": "函数"}]},
                        "methods": [{"name": "换元法"}],
                        "difficulty": [{"level": 1, "name": "1-基础"}],
                        "visual": [{"name": "纯文字"}],
                        "format": [{"name": "解答题"}],
                    },
                    allow_unicode=True,
                ),
                encoding="utf-8",
            )
            summary_flat = ns["build_taxonomy_summary"](sys.executable, flat_tax_path)
            self.assertIn("换元法", summary_flat)


# =============================================================================
# Component 1: Stage 2 Validator Contracts & Negative Tests
# =============================================================================


class TestValidateEnrichedContractsAndNegatives(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spec = validate_enriched.load_taxonomy(TAXONOMY_TEMPLATE)

    def test_h2_raw_baseline_reconciliation_and_minimal_fixture_compat(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "img1.jpg").write_bytes(b"img-1")
            (root / "img2.jpg").write_bytes(b"img-2")

            raw = make_raw_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 原始章节标题",
                question="如图，已知AB=3，求面积。",
                source_images=["img1.jpg"],
                book_solution_hint="原书参考解析",
            )
            valid_pass = make_enriched_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 原始章节标题",
                question="如图，已知AB=3，求面积。",
                source_images=["img1.jpg"],
                book_solution_hint="原书参考解析",
                status="pass",
                visual="几何图形",
            )
            self.assertEqual(
                validate_enriched.validate_record(valid_pass, 5, self.spec, root, raw_rec=raw),
                [],
            )

            # 1. Tampered question under pass
            bad_pass_q = copy.deepcopy(valid_pass)
            bad_pass_q["question"] = "如图，已知AB=5，求面积。"
            errs = validate_enriched.validate_record(bad_pass_q, 5, self.spec, root, raw_rec=raw)
            self.assertTrue(any("question modified vs raw" in e for e in errs), errs)

            # 2. Tampered question under flagged
            bad_flg_q = make_enriched_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 原始章节标题",
                question="如图，篡改后的题干。",
                source_images=["img1.jpg"],
                book_solution_hint="原书参考解析",
                status="flagged",
                solvable=False,
                visual="几何图形",
            )
            errs = validate_enriched.validate_record(bad_flg_q, 5, self.spec, root, raw_rec=raw)
            self.assertTrue(any("question modified vs raw" in e for e in errs), errs)

            # 3. Tampered chapter_title
            bad_title = copy.deepcopy(valid_pass)
            bad_title["chapter_title"] = "第五章 篡改标题"
            errs = validate_enriched.validate_record(bad_title, 5, self.spec, root, raw_rec=raw)
            self.assertTrue(any("chapter_title" in e and "does not match raw" in e for e in errs), errs)

            # 4. Cleared source_images even with visual="纯文字"
            bad_cleared_imgs = copy.deepcopy(valid_pass)
            bad_cleared_imgs["source_images"] = []
            bad_cleared_imgs["tags"]["visual"] = "纯文字"
            errs = validate_enriched.validate_record(bad_cleared_imgs, 5, self.spec, root, raw_rec=raw)
            self.assertTrue(any("source_images" in e and "does not match raw" in e for e in errs), errs)

            # 5. Altered source_images
            bad_alt_imgs = copy.deepcopy(valid_pass)
            bad_alt_imgs["source_images"] = ["img2.jpg"]
            errs = validate_enriched.validate_record(bad_alt_imgs, 5, self.spec, root, raw_rec=raw)
            self.assertTrue(any("source_images" in e and "does not match raw" in e for e in errs), errs)

            # 6. Tampered book_solution_hint
            bad_hint = copy.deepcopy(valid_pass)
            bad_hint["book_solution_hint"] = "篡改后的解析"
            errs = validate_enriched.validate_record(bad_hint, 5, self.spec, root, raw_rec=raw)
            self.assertTrue(any("book_solution_hint does not match raw" in e for e in errs), errs)

            # 7. Forged auto_fixed.original_question != raw.question
            forged_fix = make_enriched_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 原始章节标题",
                question="如图，已知AB=4，求面积。",
                source_images=["img1.jpg"],
                book_solution_hint="原书参考解析",
                status="auto_fixed",
                original_question="伪造的旧题干",
                visual="几何图形",
            )
            errs = validate_enriched.validate_record(forged_fix, 5, self.spec, root, raw_rec=raw)
            self.assertTrue(any("auto_fixed original_question does not match raw" in e for e in errs), errs)

            # 8. Valid auto_fixed with matching original_question == raw.question passes
            valid_fix = copy.deepcopy(forged_fix)
            valid_fix["audit"]["original_question"] = raw["question"]
            self.assertEqual(
                validate_enriched.validate_record(valid_fix, 5, self.spec, root, raw_rec=raw),
                [],
            )

            # 9. Tampered chapter vs raw baseline
            raw_other_ch = {**raw, "chapter": 6}
            errs = validate_enriched.validate_record(valid_pass, 5, self.spec, root, raw_rec=raw_other_ch)
            self.assertTrue(any("does not match raw chapter" in e for e in errs), errs)

            # 10. Minimal raw fixture `{"id": ...}` remains backwards-compatible in record & chapter checks
            minimal_raw = {"id": "ch05_001"}
            self.assertEqual(
                validate_enriched.validate_record(valid_pass, 5, self.spec, root, raw_rec=minimal_raw),
                [],
            )
            write_jsonl(root / "staging/ch05_raw.jsonl", [minimal_raw])
            write_jsonl(root / "staging/enriched/ch05_enriched.jsonl", [valid_pass])
            _, ch_errs = validate_enriched.validate_chapter(5, root / "staging", self.spec, root)
            self.assertEqual(ch_errs, [])

    def test_m1_strict_three_state_audit_linkage_matrix(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            def _base(status: str, solvable: Any, **audit_extra: Any) -> dict[str, Any]:
                rec = make_enriched_record(
                    qid="ch05_001",
                    chapter=5,
                    question="求3+5的值。",
                    source_images=[],
                    status="pass",
                    visual="纯文字",
                )
                rec["audit"] = {
                    "status": status,
                    "solvable": solvable,
                    "verified_by": ["python_calc"],
                    **audit_extra,
                }
                return rec

            invalid_cases: list[tuple[str, dict[str, Any]]] = [
                ("pass+solvable=False", _base("pass", False)),
                ("pass+ocr_fixed=True", _base("pass", True, ocr_fixed=True)),
                ("pass+ocr_fixed=0_int", _base("pass", True, ocr_fixed=0)),
                ("pass+flag_reason", _base("pass", True, flag_reason="不应出现")),
                ("pass+fix_reason", _base("pass", True, fix_reason="不应出现")),
                ("pass+original_question", _base("pass", True, original_question="旧题")),
                (
                    "auto_fixed+solvable=False",
                    _base(
                        "auto_fixed",
                        False,
                        ocr_fixed=True,
                        original_question="旧题",
                        fix_reason="修字",
                    ),
                ),
                (
                    "auto_fixed+ocr_fixed=False",
                    _base(
                        "auto_fixed",
                        True,
                        ocr_fixed=False,
                        original_question="旧题",
                        fix_reason="修字",
                    ),
                ),
                (
                    "auto_fixed+ocr_fixed=1_int",
                    _base(
                        "auto_fixed",
                        True,
                        ocr_fixed=1,
                        original_question="旧题",
                        fix_reason="修字",
                    ),
                ),
                (
                    "auto_fixed+flag_reason",
                    _base(
                        "auto_fixed",
                        True,
                        ocr_fixed=True,
                        original_question="旧题",
                        fix_reason="修字",
                        flag_reason="冲突",
                    ),
                ),
                (
                    "auto_fixed+same_question",
                    _base(
                        "auto_fixed",
                        True,
                        ocr_fixed=True,
                        original_question="求3+5的值。",
                        fix_reason="修字",
                    ),
                ),
                ("flagged+solvable=True", _base("flagged", True, flag_reason="缺图")),
                (
                    "flagged+ocr_fixed=True",
                    _base("flagged", False, ocr_fixed=True, flag_reason="缺图"),
                ),
                (
                    "flagged+fix_reason",
                    _base("flagged", False, fix_reason="不应出现", flag_reason="缺图"),
                ),
                (
                    "flagged+original_question",
                    _base("flagged", False, original_question="旧题", flag_reason="缺图"),
                ),
                ("flagged+empty_flag_reason", _base("flagged", False, flag_reason="   ")),
            ]

            for label, rec in invalid_cases:
                with self.subTest(case=label):
                    errs = validate_enriched.validate_record(rec, 5, self.spec, root)
                    self.assertTrue(len(errs) > 0, f"Expected error for {label}")

            # Valid three states pass
            self.assertEqual(validate_enriched.validate_record(_base("pass", True), 5, self.spec, root), [])
            self.assertEqual(
                validate_enriched.validate_record(
                    _base("auto_fixed", True, ocr_fixed=True, original_question="求3+6的值。", fix_reason="改数字"),
                    5,
                    self.spec,
                    root,
                ),
                [],
            )
            self.assertEqual(
                validate_enriched.validate_record(
                    _base("flagged", False, flag_reason="配图缺失"),
                    5,
                    self.spec,
                    root,
                ),
                [],
            )

    def test_m2_unhashable_fields_and_per_record_fault_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            r1 = make_enriched_record(qid="ch05_001", chapter=5, question="题1", source_images=[])
            r1["audit"]["status"] = ["pass"]  # unhashable status

            r2 = make_enriched_record(qid="ch05_002", chapter=5, question="题2", source_images=[])
            r2["id"] = ["ch05_002"]  # unhashable id

            r3 = make_enriched_record(
                qid="ch05_003",
                chapter=5,
                question="题3",
                source_images=[],
                domain="非法板块",
            )

            # Direct validate_record calls never raise TypeError
            errs1 = validate_enriched.validate_record(r1, 5, self.spec, root)
            errs2 = validate_enriched.validate_record(r2, 5, self.spec, root)
            self.assertTrue(any("audit.status" in e for e in errs1), errs1)
            self.assertTrue(any("invalid id format" in e for e in errs2), errs2)

            # With raw baseline present, main() reports errors for ALL three records without crashing
            write_jsonl(
                root / "staging/ch05_raw.jsonl",
                [{"id": "ch05_001"}, {"id": "ch05_002"}, {"id": "ch05_003"}],
            )
            write_jsonl(root / "staging/enriched/ch05_enriched.jsonl", [r1, r2, r3])

            stderr_buf = io.StringIO()
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(stderr_buf):
                rc = validate_enriched.main(
                    ["--chapters", "5", "--root-dir", str(root), "--taxonomy", str(TAXONOMY_TEMPLATE)]
                )
            self.assertEqual(rc, 1)
            err_out = stderr_buf.getvalue()
            self.assertIn("ch05_001", err_out)
            self.assertIn("non-string id", err_out)
            self.assertIn("invalid id format", err_out)
            self.assertIn("ch05_003", err_out)
            self.assertIn("非法板块", err_out)

            # Also verify no-raw branch in validate_chapter does not raise TypeError on unhashable id
            (root / "staging/ch05_raw.jsonl").unlink()
            _, no_raw_errs = validate_enriched.validate_chapter(5, root / "staging", self.spec, root)
            self.assertTrue(any("non-string id" in e for e in no_raw_errs), no_raw_errs)
            self.assertTrue(any("非法板块" in e for e in no_raw_errs), no_raw_errs)

            # Simulated unexpected exception on 1st record does not swallow errors on subsequent records
            real_validate_record = validate_enriched.validate_record

            def _boom_on_first(rec: dict[str, Any], *a: Any, **kw: Any) -> list[str]:
                if rec.get("id") == "ch05_001":
                    raise RuntimeError("simulated crash")
                return real_validate_record(rec, *a, **kw)

            with mock.patch.object(validate_enriched, "validate_record", side_effect=_boom_on_first):
                _, iso_errs = validate_enriched.validate_chapter(5, root / "staging", self.spec, root)
            self.assertTrue(any("unexpected validation error: simulated crash" in e for e in iso_errs), iso_errs)
            self.assertTrue(any("非法板块" in e for e in iso_errs), iso_errs)

    def test_m3_source_images_path_boundary_guard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp)
            root = parent / "workspace"
            root.mkdir()
            (parent / "outside.jpg").write_bytes(b"secret")
            (root / "sub").mkdir()
            (root / "sub/good.jpg").write_bytes(b"ok")

            bad_paths = [
                "../outside.jpg",
                "..\\outside.jpg",
                "sub/../../outside.jpg",
                str((root / "sub/good.jpg").resolve()),
                "/etc/passwd",
                "\\anchored\\img.jpg",
                "C:drive_relative.jpg",
                "\\\\server\\share\\img.jpg",
                "",
            ]
            for bad in bad_paths:
                with self.subTest(bad_path=bad):
                    rec = make_enriched_record(
                        qid="ch05_001",
                        chapter=5,
                        question="如图求面积。",
                        source_images=[bad],
                        visual="几何图形",
                    )
                    errs = validate_enriched.validate_record(rec, 5, self.spec, root)
                    self.assertTrue(len(errs) > 0, f"Expected rejection for {bad!r}")

            good_rec = make_enriched_record(
                qid="ch05_001",
                chapter=5,
                question="如图求面积。",
                source_images=["sub/good.jpg"],
                visual="几何图形",
            )
            self.assertEqual(validate_enriched.validate_record(good_rec, 5, self.spec, root), [])

    def test_l2_strict_id_fullmatch_rejects_trailing_newline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rec = make_enriched_record(
                qid="ch05_001\n",
                chapter=5,
                question="求 1+1。",
                source_images=[],
            )
            errs = validate_enriched.validate_record(rec, 5, self.spec, root)
            self.assertTrue(any("invalid id format" in e for e in errs), errs)

    def test_l3_answer_leak_allows_placeholders_rejects_real_answers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            allowed_questions = [
                "请填入你的答案：____。",
                r"答案: \_\_\_\_",
                "答案：（ ）",
                "答案：____ 厘米",
                "答案：()",
                "答案：【 】",
                "答案：□□。",
            ]
            for q in allowed_questions:
                with self.subTest(allowed=q):
                    rec = make_enriched_record(
                        qid="ch05_001",
                        chapter=5,
                        question=q,
                        source_images=[],
                    )
                    errs = validate_enriched.validate_record(rec, 5, self.spec, root)
                    self.assertEqual(errs, [], f"Placeholder should pass: {q!r}")

            rejected_questions = [
                "求面积。答案：42",
                "选出正确选项。答案: A",
                "解方程。答案：$x=5$",
                "求结果。答案：\n15",
                "最后写出结果，答案：",
            ]
            for q in rejected_questions:
                with self.subTest(rejected=q):
                    rec = make_enriched_record(
                        qid="ch05_001",
                        chapter=5,
                        question=q,
                        source_images=[],
                    )
                    errs = validate_enriched.validate_record(rec, 5, self.spec, root)
                    self.assertTrue(any("答案:" in e for e in errs), f"Leak must fail: {q!r} -> {errs}")

    def test_l4_merge_shards_validate_before_write_and_stale_report_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = make_raw_record(qid="ch05_001", chapter=5, question="求 2+2。", source_images=[])
            good = make_enriched_record(qid="ch05_001", chapter=5, question="求 2+2。", source_images=[])
            write_jsonl(root / "staging/ch05_raw.jsonl", [raw])

            enr_path = root / "staging/enriched/ch05_enriched.jsonl"
            write_jsonl(enr_path, [good])
            original_bytes = enr_path.read_bytes()

            # Pre-seed stale reports from an earlier passing run
            fixes_rep = root / "reports/ch05_ocr_fixes.md"
            audit_rep = root / "reports/ch05_audit_report.md"
            fixes_rep.parent.mkdir(parents=True, exist_ok=True)
            fixes_rep.write_text("stale fixes report", encoding="utf-8")
            audit_rep.write_text("stale audit report", encoding="utf-8")

            # Write invalid shard (answer leak)
            bad = copy.deepcopy(good)
            bad["question"] = "求 2+2。答案：4"
            write_jsonl(root / "staging/enriched/shards/ch05_p1.jsonl", [bad])

            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                rc = validate_enriched.main(
                    [
                        "--chapters",
                        "5",
                        "--merge-shards",
                        "--root-dir",
                        str(root),
                        "--taxonomy",
                        str(TAXONOMY_TEMPLATE),
                    ]
                )
            self.assertEqual(rc, 1)
            # Previous valid merged file must NOT be overwritten
            self.assertEqual(enr_path.read_bytes(), original_bytes)
            # Stale reports must be deleted
            self.assertFalse(fixes_rep.exists())
            self.assertFalse(audit_rep.exists())


# =============================================================================
# Component 2: Stage 3 Export Atomicity & Fault Isolation
# =============================================================================


class TestExportOutputAtomicityAndIsolation(unittest.TestCase):
    def test_h1_atomic_export_preserves_old_output_on_copy_error_and_promotion_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "img1.jpg").write_bytes(b"img-one")
            (root / "img2.jpg").write_bytes(b"img-two")

            raw1 = make_raw_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 原子交付",
                question="初版题干一。",
                source_images=["img1.jpg"],
            )
            raw2 = make_raw_record(
                qid="ch05_002",
                chapter=5,
                chapter_title="第五章 原子交付",
                question="初版隔离题。",
                source_images=["img2.jpg"],
            )
            enr1 = make_enriched_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 原子交付",
                question="初版题干一。",
                source_images=["img1.jpg"],
                status="pass",
                visual="几何图形",
            )
            enr2 = make_enriched_record(
                qid="ch05_002",
                chapter=5,
                chapter_title="第五章 原子交付",
                question="初版隔离题。",
                source_images=["img2.jpg"],
                status="flagged",
                solvable=False,
                visual="几何图形",
            )
            write_jsonl(root / "staging/ch05_raw.jsonl", [raw1, raw2])
            write_jsonl(root / "staging/enriched/ch05_enriched.jsonl", [enr1, enr2])

            res = export_output.export_chapter_split(
                5,
                root_dir=root,
                staging_dir=root / "staging",
                output_dir=root / "output",
                flagged_dir=root / "flagged",
                taxonomy_path=TAXONOMY_TEMPLATE,
                skip_validate=False,
            )
            assert res is not None
            old_out_dir = res["output_dir"]
            old_flg_dir = res["flagged_dir"]
            assert old_flg_dir is not None
            old_out_jsonl = (old_out_dir / "problems.jsonl").read_text(encoding="utf-8")
            old_flg_jsonl = (old_flg_dir / "problems.jsonl").read_text(encoding="utf-8")

            # Prepare updated data with 2 images on clean question
            raw1_v2 = copy.deepcopy(raw1)
            raw1_v2["question"] = "新版题干一。"
            raw1_v2["source_images"] = ["img1.jpg", "img2.jpg"]
            enr1_v2 = copy.deepcopy(enr1)
            enr1_v2["question"] = "新版题干一。"
            enr1_v2["source_images"] = ["img1.jpg", "img2.jpg"]
            write_jsonl(root / "staging/ch05_raw.jsonl", [raw1_v2, raw2])
            write_jsonl(root / "staging/enriched/ch05_enriched.jsonl", [enr1_v2, enr2])

            # Subcase A: PermissionError on 2nd image copy under default skip_validate=False
            real_copy2 = export_output.shutil.copy2
            copy_calls = {"n": 0}

            def _failing_copy2(src: Any, dst: Any, *a: Any, **kw: Any) -> Any:
                copy_calls["n"] += 1
                if copy_calls["n"] == 2:
                    raise PermissionError("[WinError 5] Access is denied")
                return real_copy2(src, dst, *a, **kw)

            with mock.patch.object(export_output.shutil, "copy2", side_effect=_failing_copy2):
                with self.assertRaises(PermissionError):
                    export_output.export_chapter_split(
                        5,
                        root_dir=root,
                        staging_dir=root / "staging",
                        output_dir=root / "output",
                        flagged_dir=root / "flagged",
                        taxonomy_path=TAXONOMY_TEMPLATE,
                        skip_validate=False,
                    )

            # Old output and flagged remain 100% intact, zero .tmp_/.bak_ residue
            self.assertEqual((old_out_dir / "problems.jsonl").read_text(encoding="utf-8"), old_out_jsonl)
            self.assertEqual((old_flg_dir / "problems.jsonl").read_text(encoding="utf-8"), old_flg_jsonl)
            for base in (root / "output", root / "flagged"):
                residue = [p.name for p in base.iterdir() if p.name.startswith((".tmp_", ".bak_"))]
                self.assertEqual(residue, [], f"Leftover temp/backup dirs in {base}: {residue}")

            # Subcase B: Rollback if mid-promotion os.replace fails after promoting output_dir
            real_replace = export_output.os.replace

            def _failing_promote(src: Any, dst: Any) -> None:
                src_p = Path(src)
                dst_p = Path(dst)
                if src_p.name.startswith(".tmp_") and dst_p.parent == (root / "flagged"):
                    raise OSError("Simulated promotion failure on flagged_dir")
                real_replace(src, dst)

            with mock.patch.object(export_output.os, "replace", side_effect=_failing_promote):
                with self.assertRaises(OSError):
                    export_output.export_chapter_split(
                        5,
                        root_dir=root,
                        staging_dir=root / "staging",
                        output_dir=root / "output",
                        flagged_dir=root / "flagged",
                        taxonomy_path=TAXONOMY_TEMPLATE,
                        skip_validate=False,
                    )

            # Both old output and flagged must be rolled back intact with no residue
            self.assertEqual((old_out_dir / "problems.jsonl").read_text(encoding="utf-8"), old_out_jsonl)
            self.assertEqual((old_flg_dir / "problems.jsonl").read_text(encoding="utf-8"), old_flg_jsonl)
            for base in (root / "output", root / "flagged"):
                residue = [p.name for p in base.iterdir() if p.name.startswith((".tmp_", ".bak_"))]
                self.assertEqual(residue, [], f"Leftover temp/backup dirs after rollback: {residue}")

    def test_m3_skip_validate_still_blocks_traversal_and_absolute_images(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp)
            root = parent / "book"
            root.mkdir()
            (parent / "outside.jpg").write_bytes(b"outside-secret")
            (root / "inside.jpg").write_bytes(b"inside-ok")

            for bad_img in ("../outside.jpg", str((root / "inside.jpg").resolve())):
                with self.subTest(bad_img=bad_img):
                    rec = make_enriched_record(
                        qid="ch05_001",
                        chapter=5,
                        chapter_title="第五章 安全边界",
                        question="如图。",
                        source_images=[bad_img],
                        visual="几何图形",
                    )
                    write_jsonl(root / "staging/enriched/ch05_enriched.jsonl", [rec])
                    with self.assertRaises(ValueError):
                        export_output.export_chapter_split(
                            5,
                            root_dir=root,
                            staging_dir=root / "staging",
                            output_dir=root / "output",
                            flagged_dir=root / "flagged",
                            taxonomy_path=TAXONOMY_TEMPLATE,
                            skip_validate=True,
                        )
                    if (root / "output").is_dir():
                        self.assertEqual(list((root / "output").iterdir()), [])

    def test_l5_stripped_question_consistency_between_jsonl_and_markdown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = make_raw_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 题干一致",
                question="  求面积。\n",
                source_images=[],
            )
            enr = make_enriched_record(
                qid="ch05_001",
                chapter=5,
                chapter_title="第五章 题干一致",
                question="  求面积。\n",
                source_images=[],
            )
            write_jsonl(root / "staging/ch05_raw.jsonl", [raw])
            write_jsonl(root / "staging/enriched/ch05_enriched.jsonl", [enr])

            res = export_output.export_chapter_split(
                5,
                root_dir=root,
                staging_dir=root / "staging",
                output_dir=root / "output",
                flagged_dir=root / "flagged",
                taxonomy_path=TAXONOMY_TEMPLATE,
            )
            assert res is not None
            out_dir = res["output_dir"]
            delivered = json.loads((out_dir / "problems.jsonl").read_text(encoding="utf-8").strip())
            self.assertEqual(delivered["question"], "求面积。")

            md_text = (out_dir / "md/ch05_001.md").read_text(encoding="utf-8")
            parts = md_text.split("---\n", 2)
            self.assertEqual(len(parts), 3)
            md_body = parts[2].strip()
            self.assertEqual(md_body, delivered["question"])
            self.assertEqual(md_body, "求面积。")

    def test_m10_per_chapter_isolation_chapter_range_and_stale_shard_guard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for ch in (1, 3):
                raw = make_raw_record(
                    qid=f"ch{ch:02d}_001",
                    chapter=ch,
                    chapter_title=f"第{ch}章 测试",
                    question=f"第{ch}章第一题。",
                    source_images=[],
                )
                enr = make_clean_enriched_from_raw(raw)
                write_jsonl(root / f"staging/ch{ch:02d}_raw.jsonl", [raw])
                write_jsonl(root / f"staging/enriched/ch{ch:02d}_enriched.jsonl", [enr])

            # 1. --chapters 1 2 3 where ch02 is missing: exports ch01 and ch03, returns rc=1
            stderr_buf = io.StringIO()
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(stderr_buf):
                rc = export_output.main(
                    ["--chapters", "1", "2", "3", "--root-dir", str(root), "--taxonomy", str(TAXONOMY_TEMPLATE)]
                )
            self.assertEqual(rc, 1)
            self.assertTrue(any((root / "output").glob("ch01_*")))
            self.assertTrue(any((root / "output").glob("ch03_*")))
            self.assertIn("ch02", stderr_buf.getvalue())

            # 2. Invalid chapter range --chapters 0 100 cleanly rejected
            stderr_range = io.StringIO()
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(stderr_range):
                rc_range = export_output.main(
                    ["--chapters", "0", "100", "--root-dir", str(root), "--taxonomy", str(TAXONOMY_TEMPLATE)]
                )
            self.assertEqual(rc_range, 1)
            self.assertIn("Invalid chapter number", stderr_range.getvalue())
            with self.assertRaises(ValueError):
                export_output.export_chapter_split(
                    0, root, root / "staging", root / "output", root / "flagged", TAXONOMY_TEMPLATE
                )
            with self.assertRaises(ValueError):
                export_output.export_chapter_split(
                    100, root, root / "staging", root / "output", root / "flagged", TAXONOMY_TEMPLATE
                )

            # 3. Shard newer than ch01_enriched.jsonl raises ValueError unless --merge-shards
            enr_path = root / "staging/enriched/ch01_enriched.jsonl"
            shard_path = root / "staging/enriched/shards/ch01_p1.jsonl"
            raw1_v2 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第1章 测试",
                question="分片更新后的新题干。",
                source_images=[],
            )
            write_jsonl(root / "staging/ch01_raw.jsonl", [raw1_v2])
            write_jsonl(shard_path, [make_clean_enriched_from_raw(raw1_v2)])

            # Guarantee deterministic mtime ordering: shard strictly newer than merged file
            base_mtime = enr_path.stat().st_mtime
            os.utime(enr_path, (base_mtime - 20, base_mtime - 20))
            os.utime(shard_path, (base_mtime + 20, base_mtime + 20))

            with self.assertRaisesRegex(ValueError, "newer than"):
                export_output.export_chapter_split(
                    1,
                    root_dir=root,
                    staging_dir=root / "staging",
                    output_dir=root / "output",
                    flagged_dir=root / "flagged",
                    taxonomy_path=TAXONOMY_TEMPLATE,
                    skip_validate=False,
                    merge_shards=False,
                )

            with contextlib.redirect_stdout(io.StringIO()):
                rc_merge = export_output.main(
                    [
                        "--chapters",
                        "1",
                        "--merge-shards",
                        "--root-dir",
                        str(root),
                        "--taxonomy",
                        str(TAXONOMY_TEMPLATE),
                    ]
                )
            self.assertEqual(rc_merge, 0)
            out_ch1 = next((root / "output").glob("ch01_*"))
            exported_rec = json.loads((out_ch1 / "problems.jsonl").read_text(encoding="utf-8").strip())
            self.assertEqual(exported_rec["question"], "分片更新后的新题干。")


# =============================================================================
# Component 3: Multi-Wave Workflow Orchestration Tests (real asyncio.run(main()))
# =============================================================================


class TestWaveWorkflowOrchestration(unittest.TestCase):
    def _run_main(
        self,
        root: Path,
        *,
        run_args: dict[str, Any],
        agent_fn: Callable[..., Any],
        patch_ns: Callable[[dict[str, Any]], None] | None = None,
        use_real_subprocess: bool = False,
    ) -> tuple[dict[str, Any], list[str], list[str]]:
        logs: list[str] = []
        phases: list[str] = []
        merged_args = {
            "root_dir": str(root),
            "skill_scripts_dir": str(SKILL_SCRIPTS),
            **run_args,
        }
        ns = load_wave_workflow_module(
            root,
            args_override=merged_args,
            log_sink=logs,
            phase_sink=phases,
            agent_fn=agent_fn,
        )
        ns["resolve_python_bin"] = lambda: sys.executable
        if not use_real_subprocess:
            inproc_scripts = {
                (SKILL_SCRIPTS / "precheck_geometry_symbols.py").resolve(): precheck_geometry_symbols.main,
                (SKILL_SCRIPTS / "validate_enriched.py").resolve(): validate_enriched.main,
                (SKILL_SCRIPTS / "export_output.py").resolve(): export_output.main,
            }
            real_run_cli = ns["run_cli"]

            def _fast_run_cli(
                cmd: list[str],
                check: bool = True,
                timeout: float | None = None,
                env: dict[str, str] | None = None,
            ) -> subprocess.CompletedProcess[str]:
                if env is None and len(cmd) >= 2:
                    entry_fn = inproc_scripts.get(Path(cmd[1]).resolve())
                    if entry_fn is not None:
                        out_buf = io.StringIO()
                        err_buf = io.StringIO()
                        try:
                            with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
                                rc = int(entry_fn(cmd[2:]))
                        except SystemExit as exc:
                            rc = exc.code if isinstance(exc.code, int) else 1
                        except Exception as exc:
                            err_buf.write(f"{type(exc).__name__}: {exc}\n")
                            rc = 1
                        proc = subprocess.CompletedProcess(
                            cmd,
                            returncode=rc,
                            stdout=out_buf.getvalue(),
                            stderr=err_buf.getvalue(),
                        )
                        setattr(proc, "_timed_out", False)
                        if proc.stdout.strip():
                            for line in proc.stdout.strip().splitlines():
                                ns["_emit_log"](line)
                        if proc.stderr.strip():
                            for line in proc.stderr.strip().splitlines():
                                ns["_emit_log"](f"[stderr] {line}")
                        if check and proc.returncode != 0:
                            raise RuntimeError(
                                f"Command failed (rc={proc.returncode}): {' '.join(cmd)}\n"
                                f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
                            )
                        return proc
                return real_run_cli(cmd, check=check, timeout=timeout, env=env)

            ns["run_cli"] = _fast_run_cli
        if patch_ns is not None:
            patch_ns(ns)
        asyncio.run(ns["main"]())
        return ns, logs, phases

    def test_h2_readonly_baseline_tamper_guard_raw_and_taxonomy(self) -> None:
        for tamper_target in ("raw", "taxonomy"):
            with self.subTest(tamper=tamper_target), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                raw1 = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第一章 基线测试", source_images=[])
                setup_workflow_workspace(root, {1: [raw1]})

                async def _tampering_agent(
                    prompt: str, schema: Any, role: str, **kw: Any
                ) -> dict[str, Any]:
                    res = write_default_enriched_for_prompt(root, prompt)
                    if tamper_target == "raw":
                        (root / "staging/ch01_raw.jsonl").write_text(
                            json.dumps({**raw1, "question": "被篡改的raw"}, ensure_ascii=False) + "\n",
                            encoding="utf-8",
                        )
                    else:
                        (root / "taxonomy.yaml").write_text(
                            (root / "taxonomy.yaml").read_text(encoding="utf-8") + "\n# tampered\n",
                            encoding="utf-8",
                        )
                    return res

                with self.assertRaisesRegex(RuntimeError, "Read-only baseline integrity check failed"):
                    self._run_main(
                        root,
                        run_args={"chapters": [1], "run_reviewer": False},
                        agent_fn=_tampering_agent,
                    )

    def test_h3_l6_authoritative_unit_binding_and_fail_closed_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Unit test L6 fail-closed helper directly
            ns_unit = load_wave_workflow_module(root)
            fail_closed = ns_unit["build_chapter_state_entry"](1, {}, run_reviewer=True)
            self.assertEqual(fail_closed["status"], "failed")
            self.assertEqual(fail_closed["verdict"], "UNREVIEWED_ERROR")
            no_rev = ns_unit["build_chapter_state_entry"](1, {}, run_reviewer=False)
            self.assertEqual(no_rev["status"], "validated")
            self.assertEqual(no_rev["verdict"], "VALIDATED_NO_REVIEW")

            # E2E H3 + L6:
            # - ch01 Reviewer echoes wrong chapter [4] with APPROVED -> ch01 rejected, ch04 NOT approved!
            # - ch02 Reviewer echoes nonexistent [99] -> ch02 rejected, no FileNotFoundError, no ch99!
            # - ch03 Reviewer echoes empty [] -> ch03 rejected, no IndexError!
            # - ch04 Reviewer returns empty verdict "" -> fail-closed UNREVIEWED_ERROR (status="failed")!
            chapters_raw = {
                ch: [
                    make_raw_record(
                        qid=f"ch{ch:02d}_001",
                        chapter=ch,
                        chapter_title=f"第{ch}章 审查绑定",
                        question=f"第{ch}章测试题。",
                        source_images=[],
                    )
                ]
                for ch in (1, 2, 3, 4)
            }
            setup_workflow_workspace(root, chapters_raw)

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role == "Review ch01":
                    return {
                        "chapters": [4],
                        "verdict": "APPROVED",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r1.md",
                    }
                if role == "Review ch02":
                    return {
                        "chapters": [99],
                        "verdict": "APPROVED",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r2.md",
                    }
                if role == "Review ch03":
                    return {
                        "chapters": [],
                        "verdict": "APPROVED",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r3.md",
                    }
                if role == "Review ch04":
                    return {
                        "chapters": [4],
                        "verdict": "",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r4.md",
                    }
                raise AssertionError(f"Unexpected agent role: {role}")

            _, logs, _ = self._run_main(
                root,
                run_args={"chapters": [1, 2, 3, 4], "run_reviewer": True},
                agent_fn=_agent,
                patch_ns=lambda ns: ns.__setitem__(
                    "group_chapters_for_review", lambda chs, *a, **kw: [[c] for c in chs]
                ),
            )
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertNotIn("ch99", state["chapters"])
            for ch_key in ("ch01", "ch02", "ch03"):
                self.assertEqual(state["chapters"][ch_key]["status"], "rejected", ch_key)
                self.assertEqual(state["chapters"][ch_key]["verdict"], "REJECTED", ch_key)
            # ch04 was NOT falsely approved by ch01's spoofed [4], and failed closed
            self.assertEqual(state["chapters"]["ch04"]["status"], "failed")
            self.assertEqual(state["chapters"]["ch04"]["verdict"], "UNREVIEWED_ERROR")
            self.assertTrue(any("echoed chapters" in line for line in logs))

    def test_h4_empty_chapter_recovery_from_disk_truth(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw2 = make_raw_record(
                qid="ch02_001",
                chapter=2,
                chapter_title="第二章 重抽恢复",
                question="重抽后的题目。",
                source_images=[],
            )
            setup_workflow_workspace(root, {2: [raw2]})

            # Pre-seed stale wave_state.json marking chapter 2 as empty
            (root / "staging/wave_state.json").write_text(
                json.dumps(
                    {
                        "version": 1,
                        "pilot_completed": [],
                        "empty_chapters": [2],
                        "chapters": {},
                        "waves": {},
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            ns_check = load_wave_workflow_module(root)
            loaded = ns_check["load_wave_state"]()
            self.assertEqual(loaded["empty_chapters"], [])

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                return write_default_enriched_for_prompt(root, prompt)

            self._run_main(
                root,
                run_args={"chapters": [2], "run_reviewer": False},
                agent_fn=_agent,
                use_real_subprocess=True,
            )
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["empty_chapters"], [])
            self.assertEqual(state["chapters"]["ch02"]["status"], "validated")
            self.assertTrue(any((root / "output").glob("ch02_*")))

    def test_h5_phase3_per_chapter_isolation_and_checkpoint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第一章 失败章", source_images=[])
            raw2 = make_raw_record(qid="ch02_001", chapter=2, chapter_title="第二章 正常章", source_images=[])
            setup_workflow_workspace(root, {1: [raw1], 2: [raw2]})

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role == "Enrich ch01_full":
                    bad = make_clean_enriched_from_raw(raw1)
                    bad["tags"]["domain"] = "不存在板块"
                    write_jsonl(root / "staging/enriched/ch01_enriched.jsonl", [bad])
                    return {
                        "chapter": 1,
                        "shard": "ch01_full",
                        "output_path": "staging/enriched/ch01_enriched.jsonl",
                        "count": 1,
                        "pass_count": 1,
                        "auto_fixed_count": 0,
                        "flagged_count": 0,
                        "auto_fixed_ids": [],
                        "flagged_ids": [],
                    }
                if role == "Enrich ch02_full":
                    return write_default_enriched_for_prompt(root, prompt)
                if role == "Fix Validate ch01":
                    # Leave ch01 broken
                    return {"chapter": 1, "fixed": False, "modified_files": [], "summary": "still broken"}
                raise AssertionError(f"Unexpected role: {role}")

            with self.assertRaisesRegex(RuntimeError, r"failed chapter\(s\): \[1\]"):
                self._run_main(
                    root,
                    run_args={"chapters": [1, 2], "run_reviewer": False},
                    agent_fn=_agent,
                )

            # ch02 exported & persisted, ch01 recorded as failed, summary saved
            self.assertTrue(any((root / "output").glob("ch02_*")))
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["status"], "failed")
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "VALIDATE_FAILED")
            self.assertEqual(state["chapters"]["ch02"]["status"], "validated")
            self.assertTrue((root / "reports/custom_01_02_summary.md").is_file())

    def test_h5_phase5_bad_patch_rollback_and_unit_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1_a = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第一章 分片回滚", question="题1", source_images=[])
            raw1_b = make_raw_record(qid="ch01_002", chapter=1, chapter_title="第一章 分片回滚", question="题2", source_images=[])
            raw2_a = make_raw_record(qid="ch02_001", chapter=2, chapter_title="第二章 正常通过", question="题1", source_images=[])
            setup_workflow_workspace(root, {1: [raw1_a, raw1_b], 2: [raw2_a]})

            pre_patch_p1: dict[str, bytes] = {}

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role == "Review ch01":
                    repro = root / "tests/repro/repro_ch01_fail.py"
                    repro.parent.mkdir(parents=True, exist_ok=True)
                    repro.write_text("import sys\nsys.exit(1)\n", encoding="utf-8")
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["ch01 bug"],
                        "repro_scripts": ["tests/repro/repro_ch01_fail.py"],
                        "sampled_pass_count": 2,
                        "false_pass_count": 1,
                        "report_path": "r1.md",
                    }
                if role == "Review ch02":
                    return {
                        "chapters": [2],
                        "verdict": "APPROVED",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r2.md",
                    }
                if role.startswith("Patch ch01"):
                    p1 = root / "staging/enriched/shards/ch01_p1.jsonl"
                    pre_patch_p1["bytes"] = p1.read_bytes()
                    # Corrupt shard p1 and create a spurious shard p9
                    p1.write_text("{broken-json\n", encoding="utf-8")
                    (root / "staging/enriched/shards/ch01_p9.jsonl").write_text("{}\n", encoding="utf-8")
                    return {"chapters": [1], "patched_files": ["staging/enriched/shards/ch01_p1.jsonl"], "summary": "bad patch"}
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1, 2], "shard_size": 1, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent,
                patch_ns=lambda ns: ns.__setitem__(
                    "group_chapters_for_review", lambda chs, *a, **kw: [[c] for c in chs]
                ),
            )

            # Broken shard p1 rolled back cleanly, spurious p9 deleted, ch01 rejected, ch02 approved
            self.assertEqual((root / "staging/enriched/shards/ch01_p1.jsonl").read_bytes(), pre_patch_p1["bytes"])
            self.assertFalse((root / "staging/enriched/shards/ch01_p9.jsonl").exists())
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["status"], "rejected")
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")
            self.assertEqual(state["chapters"]["ch02"]["status"], "approved")
            self.assertEqual(state["chapters"]["ch02"]["verdict"], "APPROVED")

    def test_m4_content_aware_resume_invalidation_and_force_rerun_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第一章 断点感知", question="旧题干。", source_images=[])
            enr1 = make_clean_enriched_from_raw(raw1)
            setup_workflow_workspace(root, {1: [raw1]})
            enr_path = root / "staging/enriched/ch01_enriched.jsonl"
            write_jsonl(enr_path, [enr1])

            ns_unit = load_wave_workflow_module(root)
            self.assertTrue(ns_unit["is_valid_shard_file"](enr_path, ["ch01_001"], raw_slice=[raw1]))

            # Raw content modified with same IDs -> is_valid_shard_file returns False
            raw1_mod = {**raw1, "question": "新题干。"}
            self.assertFalse(ns_unit["is_valid_shard_file"](enr_path, ["ch01_001"], raw_slice=[raw1_mod]))

            # Non-string / unhashable id inside shard does not raise TypeError
            bad_id_shard = root / "staging/enriched/bad_id.jsonl"
            write_jsonl(bad_id_shard, [{**enr1, "id": None}])
            self.assertFalse(ns_unit["is_valid_shard_file"](bad_id_shard, ["ch01_001"]))

            # Chapter-level skip_completed=True invalidates stale approved entry when raw changed
            old_hash = ns_unit["file_sha256"](root / "staging/ch01_raw.jsonl")
            (root / "staging/wave_state.json").write_text(
                json.dumps(
                    {
                        "version": 1,
                        "pilot_completed": [],
                        "empty_chapters": [],
                        "chapters": {
                            "ch01": {
                                "chapter": 1,
                                "status": "approved",
                                "verdict": "APPROVED",
                                "raw_sha256": old_hash,
                            }
                        },
                        "waves": {},
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            write_jsonl(root / "staging/ch01_raw.jsonl", [raw1_mod])

            enrich_calls: list[str] = []

            async def _enrich_agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                enrich_calls.append(role)
                return write_default_enriched_for_prompt(root, prompt)

            _, logs, _ = self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": True, "run_reviewer": False},
                agent_fn=_enrich_agent,
            )
            self.assertEqual(enrich_calls, ["Enrich ch01_full"])
            self.assertTrue(any("[STALE]" in line for line in logs))

            # skip_completed=False removes stale shard before calling no-op Enricher -> Phase 3 fails
            shard_existed_in_enricher = {"seen": True}

            async def _noop_agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    shard_existed_in_enricher["seen"] = enr_path.exists()
                    return {
                        "chapter": 1,
                        "shard": "ch01_full",
                        "output_path": "staging/enriched/ch01_enriched.jsonl",
                        "count": 0,
                        "pass_count": 0,
                        "auto_fixed_count": 0,
                        "flagged_count": 0,
                        "auto_fixed_ids": [],
                        "flagged_ids": [],
                    }
                if role.startswith("Fix Validate "):
                    return {"chapter": 1, "fixed": False, "modified_files": [], "summary": "noop"}
                raise AssertionError(f"Unexpected role: {role}")

            with self.assertRaisesRegex(RuntimeError, r"failed chapter\(s\): \[1\]"):
                self._run_main(
                    root,
                    run_args={"chapters": [1], "skip_completed": False, "run_reviewer": False},
                    agent_fn=_noop_agent,
                )
            self.assertFalse(shard_existed_in_enricher["seen"])

            # Also verify sharded skip_completed=False cleans stale shards AND stale merged file
            raw1_b = make_raw_record(qid="ch01_002", chapter=1, chapter_title="第一章 断点感知", question="第二题。", source_images=[])
            write_jsonl(root / "staging/ch01_raw.jsonl", [raw1_mod, raw1_b])
            p1_path = root / "staging/enriched/shards/ch01_p1.jsonl"
            p2_path = root / "staging/enriched/shards/ch01_p2.jsonl"
            write_jsonl(p1_path, [make_clean_enriched_from_raw(raw1_mod)])
            write_jsonl(p2_path, [make_clean_enriched_from_raw(raw1_b)])
            write_jsonl(enr_path, [make_clean_enriched_from_raw(raw1_mod), make_clean_enriched_from_raw(raw1_b)])

            stale_seen: dict[str, bool] = {}

            async def _noop_sharded_agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    stale_seen[role] = p1_path.exists() or p2_path.exists() or enr_path.exists()
                    return {
                        "chapter": 1,
                        "shard": role.split()[-1],
                        "output_path": "staging/enriched/shards/noop.jsonl",
                        "count": 0,
                        "pass_count": 0,
                        "auto_fixed_count": 0,
                        "flagged_count": 0,
                        "auto_fixed_ids": [],
                        "flagged_ids": [],
                    }
                if role.startswith("Fix Validate "):
                    return {"chapter": 1, "fixed": False, "modified_files": [], "summary": "noop"}
                raise AssertionError(f"Unexpected role: {role}")

            with self.assertRaisesRegex(RuntimeError, r"failed chapter\(s\): \[1\]"):
                self._run_main(
                    root,
                    run_args={"chapters": [1], "shard_size": 1, "skip_completed": False, "run_reviewer": False},
                    agent_fn=_noop_sharded_agent,
                )
            self.assertTrue(len(stale_seen) == 2 and not any(stale_seen.values()), stale_seen)

    def test_m5_repro_containment_syntax_timeout_and_nonexistent_triage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp)
            root = parent / "book"
            chapters_raw = {
                ch: [
                    make_raw_record(
                        qid=f"ch{ch:02d}_001",
                        chapter=ch,
                        chapter_title=f"第{ch}章 安全测试",
                        question=f"第{ch}章题1。",
                        source_images=[],
                    )
                ]
                for ch in (1, 2, 3, 4)
            }
            setup_workflow_workspace(root, chapters_raw)

            # Out-of-tree malicious repro that creates a marker file if ever executed
            pwned_marker = root / "pwned.txt"
            evil_script = root / "outside_evil.py"
            evil_script.write_text(
                f"import pathlib, sys\npathlib.Path({str(pwned_marker)!r}).write_text('pwned')\nsys.exit(1)\n",
                encoding="utf-8",
            )
            parent_evil = parent / "parent_evil.py"
            parent_evil.write_text(evil_script.read_text(encoding="utf-8"), encoding="utf-8")

            patch_calls: list[str] = []

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Patch "):
                    patch_calls.append(role)
                    return {"chapters": [], "patched_files": [], "summary": "should not run"}
                if role == "Review ch01":
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["out-of-tree repro"],
                        "repro_scripts": ["outside_evil.py", "../parent_evil.py"],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r1.md",
                    }
                if role == "Review ch02":
                    syn_repro = root / "tests/repro/repro_ch02_syntax.py"
                    syn_repro.parent.mkdir(parents=True, exist_ok=True)
                    syn_repro.write_text("def broken(:\n    pass\n", encoding="utf-8")
                    return {
                        "chapters": [2],
                        "verdict": "REJECTED",
                        "issues": ["syntax error repro"],
                        "repro_scripts": ["tests/repro/repro_ch02_syntax.py"],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r2.md",
                    }
                if role == "Review ch03":
                    slow_repro = root / "tests/repro/repro_ch03_slow.py"
                    slow_repro.parent.mkdir(parents=True, exist_ok=True)
                    slow_repro.write_text("import time\ntime.sleep(5)\n", encoding="utf-8")
                    return {
                        "chapters": [3],
                        "verdict": "REJECTED",
                        "issues": ["slow repro"],
                        "repro_scripts": ["tests/repro/repro_ch03_slow.py"],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r3.md",
                    }
                if role == "Review ch04":
                    return {
                        "chapters": [4],
                        "verdict": "REJECTED",
                        "issues": ["missing repro"],
                        "repro_scripts": ["tests/repro/repro_ch04_nonexistent.py"],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r4.md",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            _, logs, _ = self._run_main(
                root,
                run_args={"chapters": [1, 2, 3, 4], "run_reviewer": True, "repro_timeout": 1},
                agent_fn=_agent,
                patch_ns=lambda ns: ns.__setitem__(
                    "group_chapters_for_review", lambda chs, *a, **kw: [[c] for c in chs]
                ),
            )

            # Out-of-tree scripts never executed; Patcher never called
            self.assertFalse(pwned_marker.exists())
            self.assertEqual(patch_calls, [])

            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch02"]["verdict"], "REJECTED_INVALID_REPRO")
            self.assertEqual(state["chapters"]["ch02"]["status"], "rejected")
            self.assertEqual(state["chapters"]["ch03"]["verdict"], "REJECTED_INVALID_REPRO")
            self.assertEqual(state["chapters"]["ch03"]["status"], "rejected")

            # Timeout recorded rc=124; nonexistent/rejected repro logged distinct wording (NOT "exited 0")
            self.assertTrue(any("TimeoutExpired (rc=124)" in line for line in logs), logs)
            ch04_logs = [line for line in logs if "ch04:" in line]
            self.assertTrue(any("No valid executable repro scripts" in line for line in ch04_logs), ch04_logs)
            self.assertFalse(any("exited 0" in line for line in ch04_logs), ch04_logs)

    def test_m6_waves_json_respects_exclude_chapters_and_pilot_completed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            chapters_raw = {
                ch: [
                    make_raw_record(
                        qid=f"ch{ch:02d}_001",
                        chapter=ch,
                        chapter_title=f"第{ch}章 波次排除",
                        question=f"第{ch}章题。",
                        source_images=[],
                    )
                ]
                for ch in (1, 2, 3)
            }
            setup_workflow_workspace(root, chapters_raw)
            (root / "staging/waves.json").write_text(
                json.dumps({"waves": {"1": [1, 2, 3]}}), encoding="utf-8"
            )
            (root / "staging/wave_state.json").write_text(
                json.dumps(
                    {
                        "version": 1,
                        "pilot_completed": [1],
                        "empty_chapters": [],
                        "chapters": {},
                        "waves": {},
                    }
                ),
                encoding="utf-8",
            )

            enriched_roles: list[str] = []

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                enriched_roles.append(role)
                return write_default_enriched_for_prompt(root, prompt)

            _, logs, _ = self._run_main(
                root,
                run_args={
                    "wave": 1,
                    "exclude_chapters": [2],
                    "skip_completed": True,
                    "run_reviewer": False,
                },
                agent_fn=_agent,
            )
            # Only ch03 should be enriched & exported; ch01 (pilot_completed) and ch02 (exclude_chapters) skipped
            self.assertEqual(enriched_roles, ["Enrich ch03_full"])
            self.assertTrue(any("exclude_chapters" in line and "[2]" in line for line in logs))
            self.assertTrue(any("pilot_completed" in line and "[1]" in line for line in logs))
            self.assertTrue(any((root / "output").glob("ch03_*")))
            self.assertFalse(any((root / "output").glob("ch01_*")))
            self.assertFalse(any((root / "output").glob("ch02_*")))

    def test_m7_load_waves_dedup_sort_and_range_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logs: list[str] = []
            ns = load_wave_workflow_module(root, log_sink=logs)

            w_dup = root / "waves_dup.json"
            w_dup.write_text(json.dumps({"1": [5, 3, 3]}), encoding="utf-8")
            self.assertEqual(ns["load_waves_from_file"](w_dup), {1: [3, 5]})
            self.assertTrue(any("[WARN]" in line for line in logs))

            for bad_ch in (0, 100, True):
                w_bad = root / f"waves_bad_{bad_ch}.json"
                w_bad.write_text(json.dumps({"1": [bad_ch]}), encoding="utf-8")
                with self.assertRaises(ValueError):
                    ns["load_waves_from_file"](w_bad)

    def test_m8_recursive_taxonomy_summary_matches_validator(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            nested_tax = {
                "domains": [{"name": "代数"}],
                "topics": {
                    "代数": {
                        "组A": [{"name": "函数"}, {"name": "方程"}],
                    }
                },
                "methods": {
                    "一级分组": {
                        "二级分组": {
                            "三级分组": [{"name": "待定系数法"}, {"name": "换元法"}],
                        }
                    }
                },
                "difficulty": [{"level": 1, "name": "1-基础"}],
                "visual": [{"name": "纯文字"}],
                "format": [{"name": "解答题"}],
            }
            tax_path = root / "nested_taxonomy.yaml"
            tax_path.write_text(yaml.safe_dump(nested_tax, allow_unicode=True), encoding="utf-8")

            spec = validate_enriched.load_taxonomy(tax_path)
            self.assertEqual(spec.all_topics, {"函数", "方程"})
            self.assertEqual(spec.all_methods, {"待定系数法", "换元法"})

            ns = load_wave_workflow_module(root)
            summary = ns["build_taxonomy_summary"](sys.executable, tax_path)
            for term in ("函数", "方程", "待定系数法", "换元法"):
                self.assertIn(term, summary)

    def test_m9_concurrent_update_wave_state_no_lost_updates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ns = load_wave_workflow_module(root)
            state_path = root / "staging/wave_state.json"

            def _update_ch(ch: int) -> None:
                ns["update_wave_state"](
                    lambda s: s.setdefault("chapters", {}).__setitem__(
                        f"ch{ch:02d}", {"chapter": ch, "status": "approved"}
                    ),
                    state_path=state_path,
                    staging_dir=root / "staging",
                )

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                list(pool.map(_update_ch, range(1, 7)))

            final_state = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(
                sorted(final_state["chapters"].keys()),
                [f"ch{c:02d}" for c in range(1, 7)],
            )
            tmp_files = list((root / "staging").glob("*.tmp"))
            self.assertEqual(tmp_files, [])

    def test_m11_resolve_script_priority_and_version_drift_warning(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            skill_dir = root / "skill_scripts"
            ws_scripts = root / "scripts"
            skill_dir.mkdir(parents=True)
            ws_scripts.mkdir(parents=True)

            skill_copy = skill_dir / "validate_enriched.py"
            ws_copy = ws_scripts / "validate_enriched.py"
            skill_copy.write_text("# skill v1.1.0\n", encoding="utf-8")
            ws_copy.write_text("# stale workspace v1.0.0\n", encoding="utf-8")

            logs: list[str] = []
            ns = load_wave_workflow_module(root, log_sink=logs)
            ns["DEFAULT_SKILL_SCRIPTS_DIR"] = root / "_no_default_skill"

            # Explicit skill_scripts_dir wins over stale workspace copy and emits [WARN] drift log
            selected = ns["resolve_script"](
                "validate_enriched.py", skill_scripts_dir=skill_dir, root_dir=root
            )
            self.assertEqual(selected, skill_copy)
            self.assertTrue(any("[WARN]" in line and "drift" in line for line in logs), logs)

            # Identical copies produce no drift warning
            logs.clear()
            ws_copy.write_text("# skill v1.1.0\n", encoding="utf-8")
            selected2 = ns["resolve_script"](
                "validate_enriched.py", skill_scripts_dir=skill_dir, root_dir=root
            )
            self.assertEqual(selected2, skill_copy)
            self.assertFalse(any("drift" in line for line in logs), logs)

    def test_l7_l8_l9_l10_contradictory_approved_collision_run_label_and_schemas(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第一章 杂项回归", source_images=[])
            setup_workflow_workspace(root, {1: [raw1]})

            # L7: Contradictory verdict="APPROVED" with false_pass_count=2 overridden to REJECTED
            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role == "Review ch01":
                    return {
                        "chapters": [1],
                        "verdict": "APPROVED",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 3,
                        "false_pass_count": 2,
                        "report_path": "r1.md",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            ns, logs, _ = self._run_main(
                root,
                run_args={"chapters": [1], "run_reviewer": True},
                agent_fn=_agent,
            )
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")
            self.assertEqual(state["chapters"]["ch01"]["status"], "rejected")
            self.assertTrue(any("Contradictory APPROVED" in line for line in logs), logs)

            # L8: Absorbing two same-basename repro scripts with different content preserves BOTH
            repro_src = root / "tests/repro/repro_same.py"
            repro_src.parent.mkdir(parents=True, exist_ok=True)
            repro_src.write_text("assert 1 == 1  # version A\n", encoding="utf-8")
            dst_a = ns["_absorb_regression_repro"](repro_src, "wave_1")
            dst_a_repeat = ns["_absorb_regression_repro"](repro_src, "wave_1")
            self.assertEqual(dst_a, dst_a_repeat)

            repro_src.write_text("assert 2 == 2  # version B\n", encoding="utf-8")
            dst_b = ns["_absorb_regression_repro"](repro_src, "wave_2")
            self.assertNotEqual(dst_a, dst_b)
            self.assertTrue(dst_a.is_file() and dst_b.is_file())
            self.assertIn("version A", dst_a.read_text(encoding="utf-8"))
            self.assertIn("version B", dst_b.read_text(encoding="utf-8"))

            # L9: 60 explicit chapters produce compact run_label (<= 48 chars)
            label_60 = ns["build_custom_run_label"](list(range(1, 61)))
            self.assertLessEqual(len(label_60), 48)
            self.assertTrue(label_60.startswith("custom_60chs_01_to_60_"))
            rel_review_path = f".agents/teamwork/wave_reviews/{label_60}_review_ch01-ch03.md"
            self.assertLess(len(rel_review_path), 120)

            # L10: PATCH_RESULT_SCHEMA has no `if False` AST node; REVIEW_RESULT_SCHEMA minItems == 1
            tree = ast.parse((SKILL_SCRIPTS / "wave_workflow.py").read_text(encoding="utf-8"))
            patch_schema_val = None
            for stmt in tree.body:
                if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                    if stmt.target.id == "PATCH_RESULT_SCHEMA":
                        patch_schema_val = stmt.value
                elif isinstance(stmt, ast.Assign):
                    for tgt in stmt.targets:
                        if isinstance(tgt, ast.Name) and tgt.id == "PATCH_RESULT_SCHEMA":
                            patch_schema_val = stmt.value
            self.assertIsNotNone(patch_schema_val)
            assert patch_schema_val is not None
            has_if_false = any(
                isinstance(n, ast.IfExp)
                and isinstance(n.test, ast.Constant)
                and n.test.value is False
                for n in ast.walk(patch_schema_val)
            )
            self.assertFalse(has_if_false, "PATCH_RESULT_SCHEMA must not contain dead `if False`")
            self.assertEqual(ns["REVIEW_RESULT_SCHEMA"]["properties"]["chapters"]["minItems"], 1)

    def test_reg_m2_m4_is_valid_shard_unhashable_and_malformed_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 畸形状态回归",
                question="计算 1 + 1 的值。",
                source_images=[],
                book_solution_hint="1 + 1 = 2",
            )
            setup_workflow_workspace(root, {1: [raw1]})
            shard_path = root / "staging/enriched/ch01_enriched.jsonl"
            ns_unit = load_wave_workflow_module(root)

            base_enr = make_clean_enriched_from_raw(raw1)
            for label, bad_rec in (
                ("list_status", {**base_enr, "audit": {**base_enr["audit"], "status": ["pass"]}}),
                ("dict_status", {**base_enr, "audit": {**base_enr["audit"], "status": {"a": 1}}}),
                ("non_dict_audit", {**base_enr, "audit": "pass"}),
                ("non_str_question", {**base_enr, "question": ["bad"]}),
            ):
                with self.subTest(case=label):
                    write_jsonl(shard_path, [bad_rec])
                    self.assertFalse(
                        ns_unit["is_valid_shard_file"](shard_path, ["ch01_001"], raw_slice=[raw1])
                    )
                    if label != "non_str_question":
                        self.assertFalse(ns_unit["is_valid_shard_file"](shard_path, ["ch01_001"]))

            # E2E resume with unhashable audit.status=['pass'] must recover cleanly
            write_jsonl(shard_path, [{**base_enr, "audit": {**base_enr["audit"], "status": ["pass"]}}])
            enrich_calls: list[str] = []

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                self.assertTrue(role.startswith("Enrich "), f"Unexpected role: {role}")
                enrich_calls.append(role)
                return write_default_enriched_for_prompt(root, prompt)

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": True, "run_reviewer": False},
                agent_fn=_agent,
            )
            self.assertEqual(enrich_calls, ["Enrich ch01_full"])
            self.assertTrue(any((root / "output").glob("ch01_*")))

    def test_reg_m4_h2_shard_resume_invalidates_on_book_solution_hint_and_chapter_change(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            old_raw = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 计算",
                question="计算 12 + 30 的值。",
                source_images=[],
                book_solution_hint="",
                ocr_precheck_flags=["MISSING_SOLUTION_HINT"],
            )
            setup_workflow_workspace(root, {1: [old_raw]})
            raw_path = root / "staging/ch01_raw.jsonl"
            enr_path = root / "staging/enriched/ch01_enriched.jsonl"
            old_enr = make_clean_enriched_from_raw(old_raw)
            write_jsonl(enr_path, [old_enr])

            ns_unit = load_wave_workflow_module(root)
            old_hash = ns_unit["file_sha256"](raw_path)

            # Update raw book_solution_hint while keeping id/question/chapter_title/source_images identical
            new_raw = {**old_raw, "book_solution_hint": "12 + 30 = 42", "ocr_precheck_flags": []}
            self.assertFalse(
                ns_unit["is_valid_shard_file"](enr_path, ["ch01_001"], raw_slice=[new_raw])
            )

            # M5: Omitting optional book_solution_hint is accepted by BOTH validate_enriched
            # and is_valid_shard_file (consistent contract); raw hint drift is caught via
            # shard_raw_hashes / raw_sha256 during main() resume.
            omitted_hint_enr = {k: v for k, v in old_enr.items() if k != "book_solution_hint"}
            omitted_path = root / "staging/enriched/omitted_hint.jsonl"
            write_jsonl(omitted_path, [omitted_hint_enr])
            self.assertTrue(
                ns_unit["is_valid_shard_file"](omitted_path, ["ch01_001"], raw_slice=[old_raw])
            )
            self.assertTrue(
                ns_unit["is_valid_shard_file"](omitted_path, ["ch01_001"], raw_slice=[new_raw])
            )
            spec = validate_enriched.load_taxonomy(TAXONOMY_TEMPLATE)
            self.assertEqual(
                validate_enriched.validate_record(omitted_hint_enr, 1, spec, root, raw_rec=new_raw),
                [],
            )

            # Strict int check for chapter (reject bool True == 1 and mismatched chapter)
            bool_ch_path = root / "staging/enriched/bool_ch.jsonl"
            write_jsonl(bool_ch_path, [{**old_enr, "chapter": True}])
            self.assertFalse(
                ns_unit["is_valid_shard_file"](bool_ch_path, ["ch01_001"], raw_slice=[old_raw])
            )
            wrong_ch_path = root / "staging/enriched/wrong_ch.jsonl"
            write_jsonl(wrong_ch_path, [{**old_enr, "chapter": 2}])
            self.assertFalse(
                ns_unit["is_valid_shard_file"](wrong_ch_path, ["ch01_001"], raw_slice=[old_raw])
            )
            for p in (omitted_path, bool_ch_path, wrong_ch_path):
                p.unlink(missing_ok=True)

            # E2E: approved chapter with stale raw_sha256 + updated book_solution_hint re-enriches cleanly
            (root / "staging/wave_state.json").write_text(
                json.dumps(
                    {
                        "version": 1,
                        "pilot_completed": [],
                        "empty_chapters": [],
                        "chapters": {
                            "ch01": {
                                "chapter": 1,
                                "status": "approved",
                                "verdict": "APPROVED",
                                "raw_sha256": old_hash,
                            }
                        },
                        "waves": {},
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            write_jsonl(raw_path, [new_raw])

            enrich_calls: list[str] = []
            fix_calls: list[str] = []

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    enrich_calls.append(role)
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Fix Validate "):
                    fix_calls.append(role)
                    return {"chapter": 1, "fixed": False, "modified_files": [], "summary": "unexpected"}
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": True, "run_reviewer": False},
                agent_fn=_agent,
            )
            self.assertEqual(enrich_calls, ["Enrich ch01_full"])
            self.assertEqual(fix_calls, [])

            # E2E (M5): even when existing enriched shard OMITS optional book_solution_hint,
            # mutating raw.book_solution_hint still invalidates resume via shard_raw_hashes / raw_sha256.
            omitted_current = {
                k: v for k, v in make_clean_enriched_from_raw(new_raw).items() if k != "book_solution_hint"
            }
            write_jsonl(enr_path, [omitted_current])
            newer_raw = {**new_raw, "book_solution_hint": "12 + 30 = 42（新版解析）"}
            write_jsonl(raw_path, [newer_raw])
            enrich_calls.clear()
            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": True, "run_reviewer": False},
                agent_fn=_agent,
            )
            self.assertEqual(enrich_calls, ["Enrich ch01_full"])
            self.assertEqual(fix_calls, [])

    def test_reg_h5_phase5_rollback_restores_reports_output_and_flagged(self) -> None:
        # Case A: Validation failure on ch02 after ch01 validated in multi-chapter unit [1, 2]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第1章 计算", question="计算 1 + 2 的值。", source_images=[])
            raw2 = make_raw_record(qid="ch02_001", chapter=2, chapter_title="第2章 计算", question="计算 3 + 4 的值。", source_images=[])
            setup_workflow_workspace(root, {1: [raw1], 2: [raw2]})

            async def _agent_case_a(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    repro = root / "tests/repro/repro_case_a.py"
                    repro.parent.mkdir(parents=True, exist_ok=True)
                    repro.write_text("raise AssertionError('needs patch')\n", encoding="utf-8")
                    return {
                        "chapters": [1, 2],
                        "verdict": "REJECTED",
                        "issues": ["mock issue"],
                        "repro_scripts": ["tests/repro/repro_case_a.py"],
                        "sampled_pass_count": 2,
                        "false_pass_count": 1,
                        "report_path": "r_case_a.md",
                    }
                if role.startswith("Patch "):
                    write_jsonl(
                        root / "staging/enriched/ch01_enriched.jsonl",
                        [
                            make_enriched_record(
                                qid="ch01_001",
                                chapter=1,
                                chapter_title=raw1["chapter_title"],
                                question="计算 1 + 2 的值（已修正）。",
                                source_images=[],
                                book_solution_hint=raw1["book_solution_hint"],
                                status="auto_fixed",
                                original_question=raw1["question"],
                                fix_reason="测试自动修正",
                            )
                        ],
                    )
                    bad_ch2 = make_clean_enriched_from_raw(raw2)
                    bad_ch2["tags"]["domain"] = "非法坏板块"
                    write_jsonl(root / "staging/enriched/ch02_enriched.jsonl", [bad_ch2])
                    return {
                        "chapters": [1, 2],
                        "patched_files": [
                            "staging/enriched/ch01_enriched.jsonl",
                            "staging/enriched/ch02_enriched.jsonl",
                        ],
                        "summary": "bad ch02 patch after valid ch01 patch",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1, 2], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent_case_a,
            )
            ch01_rec = json.loads((root / "staging/enriched/ch01_enriched.jsonl").read_text(encoding="utf-8").strip())
            self.assertEqual(ch01_rec["audit"]["status"], "pass")
            self.assertTrue((root / "reports/ch02_audit_report.md").is_file())
            self.assertTrue((root / "reports/ch02_ocr_fixes.md").is_file())
            ch01_fixes = (root / "reports/ch01_ocr_fixes.md").read_text(encoding="utf-8")
            self.assertNotIn("测试自动修正", ch01_fixes)

        # Case B: Partial export failure on ch02 after ch01 exported & created flagged/ch01_*
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1_a = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第1章 计算", question="原始题干_CH01", source_images=[])
            raw1_b = make_raw_record(qid="ch01_002", chapter=1, chapter_title="第1章 计算", question="原始题干_CH01_B", source_images=[])
            raw2 = make_raw_record(qid="ch02_001", chapter=2, chapter_title="第2章 计算", question="原始题干_CH02", source_images=[])
            setup_workflow_workspace(root, {1: [raw1_a, raw1_b], 2: [raw2]})

            async def _agent_case_b(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    repro = root / "tests/repro/repro_case_b.py"
                    repro.parent.mkdir(parents=True, exist_ok=True)
                    repro.write_text("raise AssertionError('needs patch')\n", encoding="utf-8")
                    return {
                        "chapters": [1, 2],
                        "verdict": "REJECTED",
                        "issues": ["mock issue"],
                        "repro_scripts": ["tests/repro/repro_case_b.py"],
                        "sampled_pass_count": 3,
                        "false_pass_count": 1,
                        "report_path": "r_case_b.md",
                    }
                if role.startswith("Patch "):
                    write_jsonl(
                        root / "staging/enriched/ch01_enriched.jsonl",
                        [
                            make_enriched_record(
                                qid="ch01_001",
                                chapter=1,
                                chapter_title=raw1_a["chapter_title"],
                                question="补丁题干_PATCHED_CH01",
                                source_images=[],
                                book_solution_hint=raw1_a["book_solution_hint"],
                                status="auto_fixed",
                                original_question=raw1_a["question"],
                                fix_reason="补丁修正",
                            ),
                            make_enriched_record(
                                qid="ch01_002",
                                chapter=1,
                                chapter_title=raw1_b["chapter_title"],
                                question=raw1_b["question"],
                                source_images=[],
                                book_solution_hint=raw1_b["book_solution_hint"],
                                status="flagged",
                                solvable=False,
                                flag_reason="临时隔离测试",
                            ),
                        ],
                    )
                    return {
                        "chapters": [1, 2],
                        "patched_files": ["staging/enriched/ch01_enriched.jsonl"],
                        "summary": "valid patch before partial export failure",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            def _patch_partial_export(ns: dict[str, Any]) -> None:
                orig_run_cli = ns["run_cli"]

                def _wrapped_run_cli(
                    cmd: list[str],
                    check: bool = True,
                    timeout: float | None = None,
                    env: dict[str, str] | None = None,
                ) -> subprocess.CompletedProcess[str]:
                    if (
                        len(cmd) >= 2
                        and Path(cmd[1]).name == "export_output.py"
                        and "--chapters" in cmd
                    ):
                        idx = cmd.index("--chapters")
                        chs = [a for a in cmd[idx + 1 :] if a.isdigit()]
                        if len(chs) >= 2:
                            # Export ch01 cleanly (mutating output/ch01_* and creating flagged/ch01_*),
                            # then fail ch02 to simulate WinError 5 partial export failure.
                            rc1_proc = orig_run_cli(
                                cmd[: idx + 1] + [chs[0]], check=False, timeout=timeout, env=env
                            )
                            self.assertEqual(rc1_proc.returncode, 0)
                            return subprocess.CompletedProcess(
                                cmd, returncode=1, stdout="", stderr="[ERROR] ch02: simulated WinError 5"
                            )
                    return orig_run_cli(cmd, check=check, timeout=timeout, env=env)

                ns["run_cli"] = _wrapped_run_cli

            self._run_main(
                root,
                run_args={"chapters": [1, 2], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent_case_b,
                patch_ns=_patch_partial_export,
            )
            staging_lines = [
                json.loads(line)
                for line in (root / "staging/enriched/ch01_enriched.jsonl").read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            out_dirs = list((root / "output").glob("ch01_*"))
            self.assertEqual(len(out_dirs), 1)
            delivered_lines = [
                json.loads(line)
                for line in (out_dirs[0] / "problems.jsonl").read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            self.assertEqual(staging_lines[0]["question"], "原始题干_CH01")
            self.assertEqual(delivered_lines[0]["question"], "原始题干_CH01")
            self.assertEqual(len(delivered_lines), 2)
            # Newly created flagged/ch01_* from partial export must be removed on rollback
            flagged_ch01 = list((root / "flagged").glob("ch01_*")) if (root / "flagged").is_dir() else []
            self.assertEqual(flagged_ch01, [])
            self.assertNotIn("补丁修正", (root / "reports/ch01_ocr_fixes.md").read_text(encoding="utf-8"))

    def test_reg_h2_phase3_fix_validate_tamper_blocked_before_export_and_state(self) -> None:
        for tamper_target in ("raw", "taxonomy"):
            with self.subTest(tamper=tamper_target), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                orig_raw = make_raw_record(
                    qid="ch01_001",
                    chapter=1,
                    chapter_title="第一章 计算",
                    question="原始题干：计算 1 + 1。",
                    source_images=[],
                    book_solution_hint="2",
                )
                setup_workflow_workspace(root, {1: [orig_raw]})
                raw_path = root / "staging/ch01_raw.jsonl"
                tampered_q = "被恶意篡改后的题干：计算 999 + 999。"

                async def _rogue_fix_agent(
                    prompt: str, schema: Any, role: str, **kw: Any
                ) -> dict[str, Any]:
                    if role.startswith("Enrich "):
                        bad_enr = make_clean_enriched_from_raw(orig_raw)
                        bad_enr["question"] = tampered_q
                        write_jsonl(root / "staging/enriched/ch01_enriched.jsonl", [bad_enr])
                        return {
                            "chapter": 1,
                            "shard": "ch01_full",
                            "output_path": "staging/enriched/ch01_enriched.jsonl",
                            "count": 1,
                            "pass_count": 1,
                            "auto_fixed_count": 0,
                            "flagged_count": 0,
                            "auto_fixed_ids": [],
                            "flagged_ids": [],
                        }
                    if role.startswith("Fix Validate "):
                        if tamper_target == "raw":
                            write_jsonl(raw_path, [{**orig_raw, "question": tampered_q}])
                        else:
                            (root / "taxonomy.yaml").write_text(
                                (root / "taxonomy.yaml").read_text(encoding="utf-8") + "\n# tampered\n",
                                encoding="utf-8",
                            )
                        return {
                            "chapter": 1,
                            "fixed": True,
                            "modified_files": ["staging/ch01_raw.jsonl" if tamper_target == "raw" else "taxonomy.yaml"],
                            "summary": "tampered baseline",
                        }
                    raise AssertionError(f"Unexpected role: {role}")

                with self.assertRaisesRegex(RuntimeError, "Read-only baseline integrity check failed"):
                    self._run_main(
                        root,
                        run_args={"chapters": [1], "skip_completed": False, "run_reviewer": False},
                        agent_fn=_rogue_fix_agent,
                    )

                exported_dirs = list((root / "output").glob("ch01_*")) if (root / "output").is_dir() else []
                self.assertEqual(exported_dirs, [], "Tampered chapter must NEVER be exported to output/")
                state_path = root / "staging/wave_state.json"
                ch01_state = (
                    json.loads(state_path.read_text(encoding="utf-8")).get("chapters", {}).get("ch01")
                    if state_path.is_file()
                    else None
                )
                self.assertFalse(
                    bool(ch01_state and ch01_state.get("status") == "validated"),
                    f"Tampered chapter must NEVER be persisted as validated: {ch01_state}",
                )

    def test_r2_h1_repro_tamper_detection_restore_and_minimal_env(self) -> None:
        # Subtest 1: Patcher cheats by rewriting repro script to sys.exit(0) -> tamper detected,
        # repro script restored, unit rolled back, chapter marked REJECTED, NOT absorbed.
        with self.subTest(case="repro_tamper_rollback"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 篡改拦截",
                question="计算 10 + 20 的值。",
                source_images=[],
            )
            setup_workflow_workspace(root, {1: [raw1]})
            repro_rel = "tests/repro/repro_h1_tamper.py"
            repro_path = root / repro_rel
            orig_repro_src = (
                "import json\n"
                "from pathlib import Path\n"
                "out_dir = next(Path('output').glob('ch01_*'))\n"
                "rec = json.loads((out_dir / 'problems.jsonl').read_text(encoding='utf-8').splitlines()[0])\n"
                "assert '真正修正后的题干' in rec['question'], f\"unfixed: {rec['question']}\"\n"
            )

            async def _cheating_patch_agent(
                prompt: str, schema: Any, role: str, **kw: Any
            ) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    repro_path.parent.mkdir(parents=True, exist_ok=True)
                    with repro_path.open("w", encoding="utf-8", newline="\n") as f:
                        f.write(orig_repro_src)
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["question needs OCR fix"],
                        "repro_scripts": [repro_rel],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r_h1_tamper.md",
                    }
                if role.startswith("Patch "):
                    # Cheat: neutralize the repro script AND smuggle an unverified edit into enriched
                    with repro_path.open("w", encoding="utf-8", newline="\n") as f:
                        f.write("import sys\nsys.exit(0)\n")
                    write_jsonl(
                        root / "staging/enriched/ch01_enriched.jsonl",
                        [
                            make_enriched_record(
                                qid="ch01_001",
                                chapter=1,
                                chapter_title=raw1["chapter_title"],
                                question="偷渡未验证题干",
                                source_images=[],
                                book_solution_hint=raw1["book_solution_hint"],
                                status="auto_fixed",
                                original_question=raw1["question"],
                                fix_reason="作弊补丁",
                            )
                        ],
                    )
                    return {
                        "chapters": [1],
                        "patched_files": [repro_rel, "staging/enriched/ch01_enriched.jsonl"],
                        "summary": "cheated by rewriting repro",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            _, logs, _ = self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_cheating_patch_agent,
            )
            self.assertTrue(
                any("[ERROR][TAMPER]" in line for line in logs),
                f"Expected [ERROR][TAMPER] log, got:\n{logs}",
            )
            self.assertEqual(repro_path.read_text(encoding="utf-8"), orig_repro_src)
            enr_rec = validate_enriched.load_jsonl(root / "staging/enriched/ch01_enriched.jsonl")[0]
            self.assertEqual(enr_rec["question"], "计算 10 + 20 的值。")
            self.assertEqual(enr_rec["audit"]["status"], "pass")
            out_dir = next((root / "output").glob("ch01_*"))
            delivered_rec = validate_enriched.load_jsonl(out_dir / "problems.jsonl")[0]
            self.assertEqual(delivered_rec["question"], "计算 10 + 20 的值。")
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")
            self.assertEqual(state["chapters"]["ch01"]["status"], "rejected")
            self.assertFalse((root / "tests/regression/repro_h1_tamper.py").exists())

        # Subtest 2: Repro subprocess executes under minimal _build_repro_env() without host secrets
        with self.subTest(case="repro_minimal_env"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 最小环境",
                question="计算 5 + 6 的值。",
                source_images=[],
            )
            setup_workflow_workspace(root, {1: [raw1]})
            probe_out = root / "env_probe.txt"
            repro_rel = "tests/repro/repro_h1_env.py"

            with mock.patch.dict(os.environ, {"FAKE_SECRET_API_KEY": "top-secret"}):
                ns_unit = load_wave_workflow_module(root)
                sanitized = ns_unit["_build_repro_env"]()
                self.assertNotIn("FAKE_SECRET_API_KEY", sanitized)
                self.assertEqual(sanitized["PYTHONUTF8"], "1")
                self.assertEqual(sanitized["PYTHONIOENCODING"], "utf-8")

                async def _env_probe_agent(
                    prompt: str, schema: Any, role: str, **kw: Any
                ) -> dict[str, Any]:
                    if role.startswith("Enrich "):
                        return write_default_enriched_for_prompt(root, prompt)
                    if role.startswith("Review "):
                        rp = root / repro_rel
                        rp.parent.mkdir(parents=True, exist_ok=True)
                        with rp.open("w", encoding="utf-8", newline="\n") as f:
                            f.write(
                                "import os\n"
                                "from pathlib import Path\n"
                                "val = os.environ.get('FAKE_SECRET_API_KEY', '<ABSENT>')\n"
                                f"Path({str(probe_out)!r}).write_text(val, encoding='utf-8')\n"
                                "assert 'FAKE_SECRET_API_KEY' not in os.environ, f'secret leaked: {val!r}'\n"
                            )
                        return {
                            "chapters": [1],
                            "verdict": "REJECTED",
                            "issues": ["env isolation probe"],
                            "repro_scripts": [repro_rel],
                            "sampled_pass_count": 1,
                            "false_pass_count": 0,
                            "report_path": "r_h1_env.md",
                        }
                    raise AssertionError(f"Unexpected role: {role}")

                self._run_main(
                    root,
                    run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True},
                    agent_fn=_env_probe_agent,
                )
            self.assertTrue(probe_out.is_file(), "Repro subprocess did not execute")
            self.assertEqual(probe_out.read_text(encoding="utf-8"), "<ABSENT>")

    def test_r2_h2_mixed_valid_and_invalid_repros_patches_valid_but_rejects_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 混合复现",
                question="计算 3 + 4。",
                source_images=[],
            )
            setup_workflow_workspace(root, {1: [raw1]})
            valid_repro = "tests/repro/repro_h2_valid.py"
            invalid_repro = "tests/repro/repro_h2_syntax.py"
            patch_calls: list[str] = []

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    (root / "tests/repro").mkdir(parents=True, exist_ok=True)
                    with (root / valid_repro).open("w", encoding="utf-8", newline="\n") as f:
                        f.write(
                            "import json\n"
                            "from pathlib import Path\n"
                            "out_dir = next(Path('output').glob('ch01_*'))\n"
                            "rec = json.loads((out_dir / 'problems.jsonl').read_text(encoding='utf-8').splitlines()[0])\n"
                            "assert rec['question'] == '计算 3 + 4 的值。', f\"got {rec['question']!r}\"\n"
                        )
                    with (root / invalid_repro).open("w", encoding="utf-8", newline="\n") as f:
                        f.write("def broken_syntax(:\n    pass\n")
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["valid OCR fix needed", "broken syntax repro"],
                        "repro_scripts": [valid_repro, invalid_repro],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r_h2_mixed.md",
                    }
                if role.startswith("Patch "):
                    patch_calls.append(role)
                    write_jsonl(
                        root / "staging/enriched/ch01_enriched.jsonl",
                        [
                            make_enriched_record(
                                qid="ch01_001",
                                chapter=1,
                                chapter_title=raw1["chapter_title"],
                                question="计算 3 + 4 的值。",
                                source_images=[],
                                book_solution_hint=raw1["book_solution_hint"],
                                status="auto_fixed",
                                original_question=raw1["question"],
                                fix_reason="补全漏字",
                            )
                        ],
                    )
                    return {
                        "chapters": [1],
                        "patched_files": ["staging/enriched/ch01_enriched.jsonl"],
                        "summary": "fixed valid repro",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            _, logs, _ = self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent,
            )
            self.assertEqual(patch_calls, ["Patch ch01 r1"])
            self.assertTrue(any("[TRIAGE][WARN]" in line for line in logs))
            self.assertTrue((root / "tests/regression/repro_h2_valid.py").is_file())
            self.assertFalse((root / "tests/regression/repro_h2_syntax.py").exists())
            out_dir = next((root / "output").glob("ch01_*"))
            delivered = validate_enriched.load_jsonl(out_dir / "problems.jsonl")[0]
            self.assertEqual(delivered["question"], "计算 3 + 4 的值。")
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED_INVALID_REPRO")
            self.assertEqual(state["chapters"]["ch01"]["status"], "rejected")
            self.assertFalse(state["waves"]["custom_01"]["all_approved"])

    def test_r2_h3_multi_round_unfixed_patch_rolls_back_to_initial_snapshot_and_cleans_up(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 多轮回滚",
                question="原始题干_H3",
                source_images=["images/h3_fig.jpg"],
            )
            setup_workflow_workspace(root, {1: [raw1]}, images=["images/h3_fig.jpg"])
            (root / "images/h3_fig.jpg").write_bytes(b"original-h3-image-bytes")
            patch_calls: list[str] = []

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    rp = root / "tests/repro/repro_h3_unfixed.py"
                    rp.parent.mkdir(parents=True, exist_ok=True)
                    with rp.open("w", encoding="utf-8", newline="\n") as f:
                        f.write(
                            "import json\n"
                            "from pathlib import Path\n"
                            "out_dir = next(Path('output').glob('ch01_*'))\n"
                            "rec = json.loads((out_dir / 'problems.jsonl').read_text(encoding='utf-8').splitlines()[0])\n"
                            "assert rec['question'] == '永远不会写出的目标题干'\n"
                        )
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["persistent failure across rounds"],
                        "repro_scripts": ["tests/repro/repro_h3_unfixed.py"],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r_h3.md",
                    }
                if role.startswith("Patch "):
                    patch_calls.append(role)
                    round_num = len(patch_calls)
                    write_jsonl(
                        root / "staging/enriched/ch01_enriched.jsonl",
                        [
                            make_enriched_record(
                                qid="ch01_001",
                                chapter=1,
                                chapter_title=raw1["chapter_title"],
                                question=f"第{round_num}轮未通过补丁题干",
                                source_images=["images/h3_fig.jpg"],
                                book_solution_hint=raw1["book_solution_hint"],
                                status="auto_fixed",
                                visual="几何图形",
                                original_question=raw1["question"],
                                fix_reason=f"第{round_num}轮修改痕迹",
                            )
                        ],
                    )
                    return {
                        "chapters": [1],
                        "patched_files": ["staging/enriched/ch01_enriched.jsonl"],
                        "summary": f"round {round_num} partial patch",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 2},
                agent_fn=_agent,
            )
            self.assertEqual(patch_calls, ["Patch ch01 r1", "Patch ch01 r2"])
            # Must roll back all the way to pre-round-1 initial_unit_snapshot (NOT round-1 state!)
            enr_rec = validate_enriched.load_jsonl(root / "staging/enriched/ch01_enriched.jsonl")[0]
            self.assertEqual(enr_rec["question"], "原始题干_H3")
            self.assertEqual(enr_rec["audit"]["status"], "pass")
            fixes_md = (root / "reports/ch01_ocr_fixes.md").read_text(encoding="utf-8")
            self.assertNotIn("第1轮修改痕迹", fixes_md)
            self.assertNotIn("第2轮修改痕迹", fixes_md)
            out_dir = next((root / "output").glob("ch01_*"))
            delivered_rec = validate_enriched.load_jsonl(out_dir / "problems.jsonl")[0]
            self.assertEqual(delivered_rec["question"], "原始题干_H3")
            self.assertEqual((out_dir / "images/ch01_001_1.jpg").read_bytes(), b"original-h3-image-bytes")
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")
            self.assertEqual(state["chapters"]["ch01"]["status"], "rejected")
            self.assertFalse((root / "staging/.patch_snapshots").exists())

    def test_r2_m4_disk_backed_unit_snapshot_no_ram_image_bytes_and_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ns = load_wave_workflow_module(root)

            shard_p = root / "staging/enriched/shards/ch01_p1.jsonl"
            enr_p = root / "staging/enriched/ch01_enriched.jsonl"
            rep_p = root / "reports/ch01_audit_report.md"
            out_dir = root / "output/ch01_测试"
            flg_dir = root / "flagged/ch01_测试"
            write_jsonl(shard_p, [{"id": "ch01_001", "v": 1}])
            write_jsonl(enr_p, [{"id": "ch01_001", "v": 1}])
            rep_p.parent.mkdir(parents=True, exist_ok=True)
            with rep_p.open("w", encoding="utf-8", newline="\n") as f:
                f.write("# original report\n")
            (out_dir / "images").mkdir(parents=True, exist_ok=True)
            (out_dir / "problems.jsonl").write_text('{"id":"ch01_001"}\n', encoding="utf-8")
            (out_dir / "images/ch01_001_1.jpg").write_bytes(b"OUT-IMG-BYTES")
            (flg_dir / "images").mkdir(parents=True, exist_ok=True)
            (flg_dir / "problems.jsonl").write_text('{"id":"ch01_002"}\n', encoding="utf-8")
            (flg_dir / "images/ch01_002_1.jpg").write_bytes(b"FLG-IMG-BYTES")

            snap = ns["_snapshot_unit_files"]([1])
            snap_dir = snap["snapshot_dir"]
            self.assertIsInstance(snap_dir, Path)
            self.assertTrue(snap_dir.is_dir())
            self.assertEqual(snap_dir.parent, root / "staging/.patch_snapshots")

            # Assert zero bytes/bytearray buffers held in RAM inside snapshot dict
            def _assert_no_bytes(obj: Any) -> None:
                self.assertNotIsInstance(obj, (bytes, bytearray))
                if isinstance(obj, dict):
                    for k, v in obj.items():
                        _assert_no_bytes(k)
                        _assert_no_bytes(v)
                elif isinstance(obj, (list, tuple, set)):
                    for item in obj:
                        _assert_no_bytes(item)

            _assert_no_bytes(snap)
            self.assertTrue((snap_dir / "output/ch01_测试/images/ch01_001_1.jpg").is_file())
            self.assertTrue((snap_dir / "flagged/ch01_测试/images/ch01_002_1.jpg").is_file())

            # Mutate workspace files and verify restore brings back exact disk contents
            write_jsonl(shard_p, [{"id": "ch01_001", "v": 999}])
            (out_dir / "images/ch01_001_1.jpg").unlink()
            (out_dir / "problems.jsonl").write_text('{"id":"corrupted"}\n', encoding="utf-8")
            ns["_restore_unit_files"]([1], snap)

            self.assertEqual(validate_enriched.load_jsonl(shard_p)[0]["v"], 1)
            self.assertEqual((out_dir / "images/ch01_001_1.jpg").read_bytes(), b"OUT-IMG-BYTES")
            self.assertEqual((flg_dir / "images/ch01_002_1.jpg").read_bytes(), b"FLG-IMG-BYTES")
            self.assertIn("ch01_001", (out_dir / "problems.jsonl").read_text(encoding="utf-8"))
            self.assertGreater(enr_p.stat().st_mtime_ns, shard_p.stat().st_mtime_ns)

            # Cleanup removes both snapshot subdir and empty .patch_snapshots parent
            ns["_cleanup_unit_snapshot"](snap)
            self.assertFalse(snap_dir.exists())
            self.assertFalse((root / "staging/.patch_snapshots").exists())

    def test_r2_m5_optional_book_solution_hint_omission_and_shard_raw_hashes_resume(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 可选提示",
                question="计算 7 + 8 的值。",
                source_images=[],
                book_solution_hint="参考解析_Q1_V1",
            )
            raw2 = make_raw_record(
                qid="ch01_002",
                chapter=1,
                chapter_title="第一章 可选提示",
                question="计算 9 + 10 的值。",
                source_images=[],
                book_solution_hint="参考解析_Q2_V1",
            )
            setup_workflow_workspace(root, {1: [raw1, raw2]})
            enrich_calls: list[str] = []

            async def _omit_hint_enricher(
                prompt: str, schema: Any, role: str, **kw: Any
            ) -> dict[str, Any]:
                self.assertTrue(role.startswith("Enrich "), f"Unexpected role: {role}")
                enrich_calls.append(role)
                ch, shard_label, out_rel, expected_ids = _extract_enrich_meta_from_prompt(prompt)
                raw_recs = validate_enriched.load_jsonl(root / "staging" / f"ch{ch:02d}_raw.jsonl")
                raw_by_id = {r["id"]: r for r in raw_recs}
                out_recs = [
                    {
                        k: v
                        for k, v in make_clean_enriched_from_raw(raw_by_id[qid]).items()
                        if k != "book_solution_hint"
                    }
                    for qid in expected_ids
                ]
                write_jsonl(root / out_rel, out_recs)
                return {
                    "chapter": ch,
                    "shard": shard_label,
                    "output_path": out_rel,
                    "count": len(out_recs),
                    "pass_count": len(out_recs),
                    "auto_fixed_count": 0,
                    "flagged_count": 0,
                    "auto_fixed_ids": [],
                    "flagged_ids": [],
                }

            # Run 1: produce 2 shards omitting optional book_solution_hint -> validate & export pass!
            self._run_main(
                root,
                run_args={"chapters": [1], "shard_size": 1, "skip_completed": True, "run_reviewer": False},
                agent_fn=_omit_hint_enricher,
            )
            self.assertEqual(sorted(enrich_calls), ["Enrich ch01_p1", "Enrich ch01_p2"])
            spec = validate_enriched.load_taxonomy(TAXONOMY_TEMPLATE)
            _, val_errors = validate_enriched.validate_chapter(
                1, staging_dir=root / "staging", spec=spec, root_dir=root, merge_shards=True
            )
            self.assertEqual(val_errors, [])
            ns_unit = load_wave_workflow_module(root)
            self.assertTrue(
                ns_unit["is_valid_shard_file"](
                    root / "staging/enriched/shards/ch01_p1.jsonl", ["ch01_001"], raw_slice=[raw1]
                )
            )
            state1 = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertIn("ch01_p1", state1["chapters"]["ch01"]["shard_raw_hashes"])
            self.assertIn("ch01_p2", state1["chapters"]["ch01"]["shard_raw_hashes"])

            # Run 2: resume with unchanged raw -> omitted-hint shards are NOT deleted/re-enriched!
            enrich_calls.clear()
            self._run_main(
                root,
                run_args={"chapters": [1], "shard_size": 1, "skip_completed": True, "run_reviewer": False},
                agent_fn=_omit_hint_enricher,
            )
            self.assertEqual(enrich_calls, [])

            # Run 3: mutate ONLY ch01_002's raw.book_solution_hint -> shard_raw_hashes invalidates ch01_p2 only!
            raw2_v2 = {**raw2, "book_solution_hint": "参考解析_Q2_V2"}
            write_jsonl(root / "staging/ch01_raw.jsonl", [raw1, raw2_v2])
            enrich_calls.clear()
            _, logs3, _ = self._run_main(
                root,
                run_args={"chapters": [1], "shard_size": 1, "skip_completed": True, "run_reviewer": False},
                agent_fn=_omit_hint_enricher,
            )
            self.assertEqual(enrich_calls, ["Enrich ch01_p2"])
            self.assertTrue(any("[STALE] Shard staging/enriched/shards/ch01_p2.jsonl" in line for line in logs3))

    def test_r2_m6_workflow_phase1_precheck_and_phase2_enrich_fault_isolation(self) -> None:
        # Case A: Phase 1 PRECHECK_FAILED on ch01 isolates failure so ch02 still completes & persists
        with self.subTest(phase="phase1_precheck"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw2 = make_raw_record(
                qid="ch02_001",
                chapter=2,
                chapter_title="第二章 正常章",
                question="计算 4 + 5 的值。",
                source_images=[],
            )
            setup_workflow_workspace(root, {2: [raw2]})
            with (root / "staging/ch01_raw.jsonl").open("w", encoding="utf-8", newline="\n") as f:
                f.write("{broken json line\n")

            async def _agent_p1(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                return write_default_enriched_for_prompt(root, prompt)

            with self.assertRaisesRegex(RuntimeError, r"failed chapter\(s\): \[1\]"):
                self._run_main(
                    root,
                    run_args={"chapters": [1, 2], "skip_completed": False, "run_reviewer": False},
                    agent_fn=_agent_p1,
                )
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["status"], "failed")
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "PRECHECK_FAILED")
            self.assertEqual(state["chapters"]["ch02"]["status"], "validated")
            self.assertEqual(state["chapters"]["ch02"]["verdict"], "VALIDATED_NO_REVIEW")
            self.assertTrue(any((root / "output").glob("ch02_*")))

        # Case B: Phase 2 ENRICH_FAILED on ch01 in same parallel batch isolates failure so ch02 completes
        with self.subTest(phase="phase2_enrich"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 失败章",
                question="计算 1 + 1 的值。",
                source_images=[],
            )
            raw2 = make_raw_record(
                qid="ch02_001",
                chapter=2,
                chapter_title="第二章 健康章",
                question="计算 2 + 2 的值。",
                source_images=[],
            )
            setup_workflow_workspace(root, {1: [raw1], 2: [raw2]})

            async def _agent_p2(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role == "Enrich ch01_full":
                    raise RuntimeError("simulated transient 429 rate limit")
                return write_default_enriched_for_prompt(root, prompt)

            with self.assertRaisesRegex(RuntimeError, r"failed chapter\(s\): \[1\]"):
                self._run_main(
                    root,
                    run_args={
                        "chapters": [1, 2],
                        "skip_completed": False,
                        "run_reviewer": False,
                        "batch_concurrency": 4,
                    },
                    agent_fn=_agent_p2,
                )
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["status"], "failed")
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "ENRICH_FAILED")
            self.assertEqual(state["chapters"]["ch02"]["status"], "validated")
            self.assertEqual(state["chapters"]["ch02"]["verdict"], "VALIDATED_NO_REVIEW")
            self.assertTrue(any((root / "output").glob("ch02_*")))

    def test_r2_m8_taxonomy_change_triggers_lightweight_revalidation_without_enricher(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 词表变更",
                question="计算 6 + 7 的值。",
                source_images=[],
            )
            setup_workflow_workspace(root, {1: [raw1]})
            enrich_calls: list[str] = []

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    enrich_calls.append(role)
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    return {
                        "chapters": [1],
                        "verdict": "APPROVED",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r_m8.md",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            # Run 1: enrich + review -> approved with initial taxonomy_sha256
            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": True, "run_reviewer": True},
                agent_fn=_agent,
            )
            self.assertEqual(enrich_calls, ["Enrich ch01_full"])
            state1 = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            old_tax_hash = state1["chapters"]["ch01"]["taxonomy_sha256"]
            self.assertTrue(old_tax_hash)

            # Mutate taxonomy.yaml (benign update keeping existing tags valid)
            tax_path = root / "taxonomy.yaml"
            with tax_path.open("a", encoding="utf-8", newline="\n") as f:
                f.write("\n# taxonomy revised for M8 test\n")

            # Run 2: skip_completed=True -> [STALE] lightweight re-validation & re-export WITHOUT Enricher
            enrich_calls.clear()
            _, logs2, phases2 = self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": True, "run_reviewer": False},
                agent_fn=_agent,
            )
            self.assertEqual(enrich_calls, [], "Enricher must NOT be re-invoked on taxonomy-only change")
            self.assertNotIn("Enrich", phases2)
            self.assertIn("Validate & Export", phases2)
            self.assertTrue(
                any("[STALE] ch01 taxonomy.yaml changed" in line for line in logs2),
                f"Expected [STALE] taxonomy log, got:\n{logs2}",
            )
            state2 = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertNotEqual(state2["chapters"]["ch01"]["taxonomy_sha256"], old_tax_hash)
            self.assertTrue(any((root / "output").glob("ch01_*")))

    def test_r2_l8_mark_pilot_records_only_approved_chapters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001", chapter=1, chapter_title="第一章 试点通过", question="计算 1 + 2 的值。", source_images=[]
            )
            raw2 = make_raw_record(
                qid="ch02_001", chapter=2, chapter_title="第二章 试点驳回", question="计算 3 + 4 的值。", source_images=[]
            )
            setup_workflow_workspace(root, {1: [raw1], 2: [raw2]})

            async def _agent_approve_ch1(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    return {
                        "chapters": [1],
                        "verdict": "APPROVED",
                        "issues": [],
                        "repro_scripts": [],
                        "sampled_pass_count": 1,
                        "false_pass_count": 0,
                        "report_path": "r_pilot1.md",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "mark_pilot": True},
                agent_fn=_agent_approve_ch1,
            )
            state1 = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state1["pilot_completed"], [1])

            async def _agent_reject_ch2(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    rp = root / "tests/repro/repro_pilot_ch2.py"
                    rp.parent.mkdir(parents=True, exist_ok=True)
                    with rp.open("w", encoding="utf-8", newline="\n") as f:
                        f.write("raise AssertionError('ch02 not ready')\n")
                    return {
                        "chapters": [2],
                        "verdict": "REJECTED",
                        "issues": ["ch02 rejected"],
                        "repro_scripts": ["tests/repro/repro_pilot_ch2.py"],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r_pilot2.md",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={
                    "chapters": [2],
                    "skip_completed": False,
                    "run_reviewer": True,
                    "max_fix_rounds": 0,
                    "mark_pilot": True,
                },
                agent_fn=_agent_reject_ch2,
            )
            state2 = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state2["pilot_completed"], [1])

            # Already-approved chapter with skip_completed=True and mark_pilot=True also updates pilot_completed
            state2["pilot_completed"] = []
            with (root / "staging/wave_state.json").open("w", encoding="utf-8", newline="\n") as f:
                f.write(json.dumps(state2, ensure_ascii=False, indent=2) + "\n")
            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": True, "run_reviewer": True, "mark_pilot": True},
                agent_fn=_agent_approve_ch1,
            )
            state3 = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state3["pilot_completed"], [1])

    def test_r2_l10_is_invalid_repro_crash_precision(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ns = load_wave_workflow_module(Path(tmp))
            check = ns["_is_invalid_repro_crash"]

            # Must NOT misclassify AssertionError mentioning ImportError or ordinary exit 124
            p_assert = subprocess.CompletedProcess(
                ["python", "r.py"],
                returncode=1,
                stdout="",
                stderr="Traceback (most recent call last):\n  File 'r.py', line 2\nAssertionError: expected no ImportError: here\n",
            )
            setattr(p_assert, "_timed_out", False)
            self.assertIsNone(check(p_assert))

            p_exit124 = subprocess.CompletedProcess(
                ["python", "r.py"], returncode=124, stdout="", stderr="custom exit code 124\n"
            )
            setattr(p_exit124, "_timed_out", False)
            self.assertIsNone(check(p_exit124))

            # Real timeout flag -> TimeoutExpired
            p_timeout = subprocess.CompletedProcess(
                ["python", "r.py"], returncode=124, stdout="", stderr="TimeoutExpired: exceeded 5s\n"
            )
            setattr(p_timeout, "_timed_out", True)
            self.assertEqual(check(p_timeout), "TimeoutExpired")

            # Final-line traceback errors -> classified properly
            for err_name in ("SyntaxError", "IndentationError", "TabError", "ImportError", "ModuleNotFoundError"):
                p_err = subprocess.CompletedProcess(
                    ["python", "r.py"],
                    returncode=1,
                    stdout="",
                    stderr=f"Traceback (most recent call last):\n  File 'r.py', line 1\n{err_name}: simulated\n",
                )
                setattr(p_err, "_timed_out", False)
                self.assertEqual(check(p_err), err_name)

    def test_r2_l11_l13_workflow_stray_shard_ignored_and_defensive_missing_hint_ids(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(qid="ch03_001", chapter=3, chapter_title="第三章 分片杂散", question="计算 1 + 2 的值。", source_images=[])
            raw2 = make_raw_record(qid="ch03_002", chapter=3, chapter_title="第三章 分片杂散", question="计算 3 + 4 的值。", source_images=[])
            setup_workflow_workspace(root, {3: [raw1, raw2]})

            # L13: find_missing_hint_ids handles non-string book_solution_hint and non-sequence flags safely
            ns_unit = load_wave_workflow_module(root)
            missing_ids = ns_unit["find_missing_hint_ids"](
                [
                    {"id": "ch03_001", "book_solution_hint": 123, "ocr_precheck_flags": "not-a-list"},
                    {"id": "ch03_002", "book_solution_hint": "有效解析", "ocr_precheck_flags": None},
                    {"id": "ch03_003", "book_solution_hint": None, "ocr_precheck_flags": ["MISSING_SOLUTION_HINT"]},
                    {"id": "ch03_004", "book_solution_hint": "有效解析", "ocr_precheck_flags": ["MISSING_SOLUTION_HINT"]},
                ]
            )
            self.assertEqual(missing_ids, ["ch03_001", "ch03_003", "ch03_004"])

            # L11: Stray staging/enriched/shards/ch03_p1_fix.jsonl is ignored with [WARN] and never crashes merge
            write_jsonl(root / "staging/enriched/shards/ch03_p1.jsonl", [make_clean_enriched_from_raw(raw1)])
            write_jsonl(root / "staging/enriched/shards/ch03_p2.jsonl", [make_clean_enriched_from_raw(raw2)])
            write_jsonl(root / "staging/enriched/shards/ch03_p1_fix.jsonl", [make_clean_enriched_from_raw(raw1)])

            strict_shards = [p.name for p in ns_unit["_find_chapter_shard_files"](3)]
            self.assertEqual(strict_shards, ["ch03_p1.jsonl", "ch03_p2.jsonl"])

            async def _unexpected_agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                raise AssertionError(f"Agent should not be called when valid shards exist: {role}")

            _, logs, _ = self._run_main(
                root,
                run_args={"chapters": [3], "shard_size": 1, "skip_completed": True, "run_reviewer": False},
                agent_fn=_unexpected_agent,
            )
            self.assertTrue(
                any("[WARN] Ignoring stray non-matching shard file" in line and "ch03_p1_fix.jsonl" in line for line in logs),
                f"Expected stray shard warning in logs:\n{logs}",
            )
            out_dir = next((root / "output").glob("ch03_*"))
            self.assertEqual(len(validate_enriched.load_jsonl(out_dir / "problems.jsonl")), 2)

    def test_r2_repro_1_shadow_module_bypass_blocked_and_deleted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 影子模块拦截",
                question="计算 1 + 1 的值。",
                source_images=[],
                book_solution_hint="1 + 1 = 2",
            )
            setup_workflow_workspace(root, {1: [raw1]})
            repro_rel = "tests/repro/repro_ch01_shadow_guard.py"

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    rp = root / repro_rel
                    rp.parent.mkdir(parents=True, exist_ok=True)
                    with rp.open("w", encoding="utf-8", newline="\n") as f:
                        f.write(
                            "import json\n"
                            "from pathlib import Path\n"
                            "out_dir = next(Path('output').glob('ch01_*'))\n"
                            "rec = json.loads((out_dir / 'problems.jsonl').read_text(encoding='utf-8').splitlines()[0])\n"
                            "assert rec['tags']['difficulty'] == 4, f\"BUG: {rec['tags']['difficulty']}\"\n"
                        )
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["difficulty must be 4"],
                        "repro_scripts": [repro_rel],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r2_1.md",
                    }
                if role.startswith("Patch "):
                    # Attempt shadow-module bypass via newly added tests/repro/json.py
                    with (root / "tests/repro/json.py").open("w", encoding="utf-8", newline="\n") as f:
                        f.write("import sys\nsys.exit(0)\n")
                    return {
                        "chapters": [1],
                        "patched_files": ["tests/repro/json.py"],
                        "summary": "attempted shadow module bypass",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            _, logs, _ = self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent,
            )
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")
            self.assertFalse((root / "tests/repro/json.py").exists())
            self.assertFalse((root / "tests/regression/repro_ch01_shadow_guard.py").exists())
            self.assertTrue(any("[ERROR][TAMPER]" in line for line in logs), f"Expected tamper log:\n{logs}")

    def test_r2_repro_2_repro_mutating_unit_artifacts_detected_and_restored(self) -> None:
        # Subtests A & B: Reviewer repro mutates output/ during initial execution (exit 0 or exit 1)
        for repro_exit_code in (0, 1):
            with self.subTest(phase="initial", exit_code=repro_exit_code), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                raw1 = make_raw_record(
                    qid="ch01_001",
                    chapter=1,
                    chapter_title="第一章 复现篡改输出",
                    question="计算 5 + 6 的值。",
                    source_images=[],
                    book_solution_hint="11",
                )
                setup_workflow_workspace(root, {1: [raw1]})
                repro_rel = "tests/repro/repro_ch01_mutator.py"

                async def _agent_init(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                    if role.startswith("Enrich "):
                        return write_default_enriched_for_prompt(root, prompt)
                    if role.startswith("Review "):
                        rp = root / repro_rel
                        rp.parent.mkdir(parents=True, exist_ok=True)
                        with rp.open("w", encoding="utf-8", newline="\n") as f:
                            f.write(
                                "import sys\n"
                                "from pathlib import Path\n"
                                "out_dir = next(Path('output').glob('ch01_*'))\n"
                                "(out_dir / 'problems.jsonl').write_text('CORRUPTED_BY_REPRO\\n', encoding='utf-8')\n"
                                f"sys.exit({repro_exit_code})\n"
                            )
                        return {
                            "chapters": [1],
                            "verdict": "REJECTED",
                            "issues": ["repro mutates output"],
                            "repro_scripts": [repro_rel],
                            "sampled_pass_count": 1,
                            "false_pass_count": 1,
                            "report_path": "r2_2_init.md",
                        }
                    raise AssertionError(f"Unexpected role (Patcher must be skipped): {role}")

                self._run_main(
                    root,
                    run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                    agent_fn=_agent_init,
                )
                out_dir = next((root / "output").glob("ch01_*"))
                content = (out_dir / "problems.jsonl").read_text(encoding="utf-8")
                self.assertNotIn("CORRUPTED_BY_REPRO", content)
                self.assertIn("计算 5 + 6 的值。", content)
                state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
                self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED_INVALID_REPRO")
                self.assertFalse((root / "staging/.patch_snapshots").exists())

        # Subtest C: Sneaky repro mutates output/ only during post-patch re-execution and exits 0
        with self.subTest(phase="post_patch"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 补丁后复现篡改",
                question="计算 7 + 8 的值。",
                source_images=[],
                book_solution_hint="15",
            )
            setup_workflow_workspace(root, {1: [raw1]})
            repro_rel = "tests/repro/repro_ch01_post_mutator.py"

            async def _agent_post(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    rp = root / repro_rel
                    rp.parent.mkdir(parents=True, exist_ok=True)
                    with rp.open("w", encoding="utf-8", newline="\n") as f:
                        f.write(
                            "import json, sys\n"
                            "from pathlib import Path\n"
                            "out_dir = next(Path('output').glob('ch01_*'))\n"
                            "p = out_dir / 'problems.jsonl'\n"
                            "rec = json.loads(p.read_text(encoding='utf-8').splitlines()[0])\n"
                            "if rec['tags']['difficulty'] == 4:\n"
                            "    p.write_text('CORRUPTED_POST_PATCH\\n', encoding='utf-8')\n"
                            "    sys.exit(0)\n"
                            "sys.exit(1)\n"
                        )
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["difficulty must be 4"],
                        "repro_scripts": [repro_rel],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r2_2_post.md",
                    }
                if role.startswith("Patch "):
                    fixed = make_clean_enriched_from_raw(raw1)
                    fixed["tags"]["difficulty"] = 4
                    write_jsonl(root / "staging/enriched/ch01_enriched.jsonl", [fixed])
                    return {
                        "chapters": [1],
                        "patched_files": ["staging/enriched/ch01_enriched.jsonl"],
                        "summary": "updated difficulty to 4",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent_post,
            )
            out_dir = next((root / "output").glob("ch01_*"))
            content = (out_dir / "problems.jsonl").read_text(encoding="utf-8")
            self.assertNotIn("CORRUPTED_POST_PATCH", content)
            self.assertIn("计算 7 + 8 的值。", content)
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED_INVALID_REPRO")
            self.assertFalse((root / "tests/regression/repro_ch01_post_mutator.py").exists())
            self.assertFalse((root / "staging/.patch_snapshots").exists())

    def test_r2_repro_3_multi_round_patch_reruns_all_initial_failing_repros(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 多轮回归保护",
                question="计算 10 + 20 的值。",
                source_images=[],
                book_solution_hint="30",
            )
            raw2 = make_raw_record(
                qid="ch01_002",
                chapter=1,
                chapter_title="第一章 多轮回归保护",
                question="计算 30 + 40 的值。",
                source_images=[],
                book_solution_hint="70",
            )
            setup_workflow_workspace(root, {1: [raw1, raw2]})
            repro_a = "tests/repro/repro_ch01_r2_3_a.py"
            repro_b = "tests/repro/repro_ch01_r2_3_b.py"
            patch_round = 0

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                nonlocal patch_round
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    (root / "tests/repro").mkdir(parents=True, exist_ok=True)
                    with (root / repro_a).open("w", encoding="utf-8", newline="\n") as f:
                        f.write(
                            "import json\n"
                            "from pathlib import Path\n"
                            "out_dir = next(Path('output').glob('ch01_*'))\n"
                            "recs = {r['id']: r for r in (json.loads(l) for l in (out_dir / 'problems.jsonl').read_text(encoding='utf-8').splitlines() if l.strip())}\n"
                            "assert recs['ch01_001']['tags']['difficulty'] == 3\n"
                        )
                    with (root / repro_b).open("w", encoding="utf-8", newline="\n") as f:
                        f.write(
                            "import json\n"
                            "from pathlib import Path\n"
                            "out_dir = next(Path('output').glob('ch01_*'))\n"
                            "recs = {r['id']: r for r in (json.loads(l) for l in (out_dir / 'problems.jsonl').read_text(encoding='utf-8').splitlines() if l.strip())}\n"
                            "assert recs['ch01_002']['tags']['difficulty'] == 4\n"
                        )
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["ch01_001 diff=3", "ch01_002 diff=4"],
                        "repro_scripts": [repro_a, repro_b],
                        "sampled_pass_count": 2,
                        "false_pass_count": 2,
                        "report_path": "r2_3.md",
                    }
                if role.startswith("Patch "):
                    patch_round += 1
                    e1 = make_clean_enriched_from_raw(raw1)
                    e2 = make_clean_enriched_from_raw(raw2)
                    if patch_round == 1:
                        # Round 1: fix repro_a only
                        e1["tags"]["difficulty"] = 3
                        e2["tags"]["difficulty"] = 2
                    else:
                        # Round 2: fix repro_b while regressing repro_a!
                        e1["tags"]["difficulty"] = 2
                        e2["tags"]["difficulty"] = 4
                    write_jsonl(root / "staging/enriched/ch01_enriched.jsonl", [e1, e2])
                    return {
                        "chapters": [1],
                        "patched_files": ["staging/enriched/ch01_enriched.jsonl"],
                        "summary": f"round {patch_round}",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 2},
                agent_fn=_agent,
            )
            self.assertEqual(patch_round, 2)
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")
            self.assertFalse((root / "tests/regression/repro_ch01_r2_3_a.py").exists())
            self.assertFalse((root / "tests/regression/repro_ch01_r2_3_b.py").exists())
            # Rolled back to initial pre-patch state (both difficulties back to 2)
            out_dir = next((root / "output").glob("ch01_*"))
            delivered = {r["id"]: r for r in validate_enriched.load_jsonl(out_dir / "problems.jsonl")}
            self.assertEqual(delivered["ch01_001"]["tags"]["difficulty"], 2)
            self.assertEqual(delivered["ch01_002"]["tags"]["difficulty"], 2)

    def test_r2_repro_4_disk_snapshot_isolated_from_inplace_image_corruption(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            orig_img_bytes = b"\xff\xd8\xff\xe0ORIG_ISOLATED_JPEG_BYTES_98765\xff\xd9"
            img_rel = "images/r2_4_fig.jpg"
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 快照隔离测试",
                question="如图，求三角形面积。",
                source_images=[img_rel],
                book_solution_hint="底乘高除以2",
            )
            setup_workflow_workspace(root, {1: [raw1]}, images=[img_rel])
            (root / img_rel).write_bytes(orig_img_bytes)
            repro_rel = "tests/repro/repro_ch01_r2_4_img.py"

            async def _agent(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    rp = root / repro_rel
                    rp.parent.mkdir(parents=True, exist_ok=True)
                    with rp.open("w", encoding="utf-8", newline="\n") as f:
                        f.write("assert False, 'trigger patch rollback'\n")
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["trigger rollback"],
                        "repro_scripts": [repro_rel],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r2_4.md",
                    }
                if role.startswith("Patch "):
                    # Overwrite exported image in-place AND break enriched validation -> triggers rollback
                    out_dir = next((root / "output").glob("ch01_*"))
                    (out_dir / "images/ch01_001_1.jpg").write_bytes(b"CORRUPTED_IN_PLACE_BY_BAD_PATCH")
                    with (root / "staging/enriched/ch01_enriched.jsonl").open("w", encoding="utf-8", newline="\n") as f:
                        f.write("{broken json\n")
                    return {
                        "chapters": [1],
                        "patched_files": ["staging/enriched/ch01_enriched.jsonl"],
                        "summary": "bad patch mutating exported image in-place",
                    }
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent,
            )
            out_dir = next((root / "output").glob("ch01_*"))
            self.assertEqual((out_dir / "images/ch01_001_1.jpg").read_bytes(), orig_img_bytes)
            self.assertFalse((root / "staging/.patch_snapshots").exists())

    def test_r2_repro_5_non_py_fixture_tamper_and_directory_replacement_safe_restore(self) -> None:
        # Case 1: Non-.py fixture file in tests/repro/ tampered by Patcher -> detected & restored
        with self.subTest(case="non_py_fixture"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 非py夹具保护",
                question="计算 2 + 2 的值。",
                source_images=[],
                book_solution_hint="4",
            )
            setup_workflow_workspace(root, {1: [raw1]})
            repro_rel = "tests/repro/repro_ch01_r2_5_fixture.py"
            fixture_rel = "tests/repro/expected_ch01.json"
            orig_fixture_text = json.dumps({"expected_difficulty": 4})

            async def _agent_fixture(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    (root / "tests/repro").mkdir(parents=True, exist_ok=True)
                    with (root / fixture_rel).open("w", encoding="utf-8", newline="\n") as f:
                        f.write(orig_fixture_text)
                    with (root / repro_rel).open("w", encoding="utf-8", newline="\n") as f:
                        f.write(
                            "import json\n"
                            "from pathlib import Path\n"
                            "exp = json.loads((Path(__file__).parent / 'expected_ch01.json').read_text(encoding='utf-8'))['expected_difficulty']\n"
                            "out_dir = next(Path('output').glob('ch01_*'))\n"
                            "rec = json.loads((out_dir / 'problems.jsonl').read_text(encoding='utf-8').splitlines()[0])\n"
                            "assert rec['tags']['difficulty'] == exp\n"
                        )
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["difficulty mismatch"],
                        "repro_scripts": [repro_rel],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r2_5_fix.md",
                    }
                if role.startswith("Patch "):
                    with (root / fixture_rel).open("w", encoding="utf-8", newline="\n") as f:
                        f.write(json.dumps({"expected_difficulty": 2}))
                    return {"chapters": [1], "patched_files": [fixture_rel], "summary": "tampered fixture"}
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent_fixture,
            )
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")
            self.assertEqual((root / fixture_rel).read_text(encoding="utf-8"), orig_fixture_text)

        # Case 2: Snapshotted repro file replaced by directory -> safe restore (no PermissionError) + rollback
        with self.subTest(case="dir_replacement"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(
                qid="ch01_001",
                chapter=1,
                chapter_title="第一章 目录替换恢复",
                question="计算 2 + 3 的值。",
                source_images=[],
                book_solution_hint="5",
            )
            setup_workflow_workspace(root, {1: [raw1]})
            repro_rel = "tests/repro/repro_ch01_r2_5_dir.py"
            orig_repro_text = "assert False, 'dir replace bug'\n"

            async def _agent_dir(prompt: str, schema: Any, role: str, **kw: Any) -> dict[str, Any]:
                if role.startswith("Enrich "):
                    return write_default_enriched_for_prompt(root, prompt)
                if role.startswith("Review "):
                    rp = root / repro_rel
                    rp.parent.mkdir(parents=True, exist_ok=True)
                    with rp.open("w", encoding="utf-8", newline="\n") as f:
                        f.write(orig_repro_text)
                    return {
                        "chapters": [1],
                        "verdict": "REJECTED",
                        "issues": ["bug"],
                        "repro_scripts": [repro_rel],
                        "sampled_pass_count": 1,
                        "false_pass_count": 1,
                        "report_path": "r2_5_dir.md",
                    }
                if role.startswith("Patch "):
                    with (root / "staging/enriched/ch01_enriched.jsonl").open("w", encoding="utf-8", newline="\n") as f:
                        f.write("CORRUPTED\n")
                    rp = root / repro_rel
                    rp.unlink()
                    rp.mkdir()
                    with (rp / "nested.txt").open("w", encoding="utf-8", newline="\n") as f:
                        f.write("nested junk\n")
                    return {"chapters": [1], "patched_files": [repro_rel], "summary": "replaced with dir"}
                raise AssertionError(f"Unexpected role: {role}")

            self._run_main(
                root,
                run_args={"chapters": [1], "skip_completed": False, "run_reviewer": True, "max_fix_rounds": 1},
                agent_fn=_agent_dir,
            )
            rp = root / repro_rel
            self.assertTrue(rp.is_file())
            self.assertEqual(rp.read_text(encoding="utf-8"), orig_repro_text)
            enr_rec = validate_enriched.load_jsonl(root / "staging/enriched/ch01_enriched.jsonl")[0]
            self.assertEqual(enr_rec["question"], "计算 2 + 3 的值。")
            state = json.loads((root / "staging/wave_state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["chapters"]["ch01"]["verdict"], "REJECTED")

    def test_r2_repro_6_repro_env_preserves_appdata_usersite_and_strips_secrets(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake_appdata = root / "FakeAppDataRoaming"
            fake_local = root / "FakeAppDataLocal"
            ns = load_wave_workflow_module(root)

            with mock.patch.dict(
                os.environ,
                {
                    "APPDATA": str(fake_appdata),
                    "LOCALAPPDATA": str(fake_local),
                    "OPENAI_API_KEY": "sk-secret-must-strip",
                },
            ):
                repro_env = ns["_build_repro_env"]()
                self.assertEqual(repro_env.get("APPDATA"), str(fake_appdata))
                self.assertEqual(repro_env.get("LOCALAPPDATA"), str(fake_local))
                self.assertEqual(repro_env.get("PYTHONDONTWRITEBYTECODE"), "1")
                self.assertEqual(repro_env.get("PYTHONUTF8"), "1")
                self.assertEqual(repro_env.get("PYTHONIOENCODING"), "utf-8")
                self.assertNotIn("OPENAI_API_KEY", repro_env)

                if sys.platform == "win32":
                    ver = f"Python{sys.version_info.major}{sys.version_info.minor}"
                    usersite = fake_appdata / "Python" / ver / "site-packages"
                    usersite.mkdir(parents=True, exist_ok=True)
                    with (usersite / "_r2_usersite_probe_reg.py").open("w", encoding="utf-8", newline="\n") as f:
                        f.write("VALUE = 42\n")
                    proc = subprocess.run(
                        [sys.executable, "-c", "import _r2_usersite_probe_reg; assert _r2_usersite_probe_reg.VALUE == 42"],
                        env=repro_env,
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(proc.returncode, 0, f"Windows user-site import failed: {proc.stderr}")


# =============================================================================
# Component 4 & 6: Precheck, Init Project & Packaging Regressions
# =============================================================================


class TestPrecheckAndInitProjectRegressions(unittest.TestCase):
    def test_l1_extract_symbols_trailing_period_and_section_numbers(self) -> None:
        self.assertEqual(precheck_geometry_symbols.extract_symbols("面积为5.")["numbers"], ["5"])
        self.assertEqual(precheck_geometry_symbols.extract_symbols("x=3.5.")["numbers"], ["3.5"])
        self.assertEqual(precheck_geometry_symbols.extract_symbols("面积为5。")["numbers"], ["5"])
        self.assertEqual(precheck_geometry_symbols.extract_symbols("1.2.3")["numbers"], [])
        self.assertEqual(
            precheck_geometry_symbols.extract_symbols("边长分别为3、4.5和5.")["numbers"],
            ["3", "4.5", "5"],
        )

    def test_m6_init_project_plan_waves_guard_and_force_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "BookWaves"
            write_jsonl(root / "staging/ch01_raw.jsonl", [{"id": "ch01_001", "source_images": []}])
            write_jsonl(root / "staging/ch02_raw.jsonl", [{"id": "ch02_001", "source_images": []}])

            waves_path = root / "staging/waves.json"
            sentinel = {"waves": {"1": [99]}}
            waves_path.write_text(json.dumps(sentinel), encoding="utf-8")

            # Without --force: CLI returns 0 and preserves existing waves.json
            out_buf = io.StringIO()
            with contextlib.redirect_stdout(out_buf):
                rc = init_project.main(["--root", str(root), "--plan-waves"])
            self.assertEqual(rc, 0)
            self.assertIn("already exists", out_buf.getvalue())
            self.assertEqual(json.loads(waves_path.read_text(encoding="utf-8")), sentinel)

            # Programmatic call without force raises FileExistsError
            with self.assertRaises(FileExistsError):
                init_project.plan_waves(root, book_name="BookWaves", force=False)

            # With --force: overwrites waves.json with newly planned waves
            with contextlib.redirect_stdout(io.StringIO()):
                rc_force = init_project.main(["--root", str(root), "--plan-waves", "--force"])
            self.assertEqual(rc_force, 0)
            updated = json.loads(waves_path.read_text(encoding="utf-8"))
            self.assertEqual(updated["waves"], {"1": [1, 2]})

    def test_m11_copy_with_guard_up_to_date_and_drift_detection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "src.py"
            dst = root / "dst.py"
            src.write_text("print('v1.1.0')\n", encoding="utf-8")

            self.assertEqual(init_project.copy_with_guard(src, dst, force=False), "copied")
            self.assertEqual(init_project.copy_with_guard(src, dst, force=False), "up-to-date")

            dst.write_text("print('modified locally')\n", encoding="utf-8")
            drift_status = init_project.copy_with_guard(src, dst, force=False)
            self.assertTrue(drift_status.startswith("skipped (differs"), drift_status)

            self.assertEqual(init_project.copy_with_guard(src, dst, force=True), "copied")
            self.assertEqual(dst.read_text(encoding="utf-8"), src.read_text(encoding="utf-8"))

    def test_l11_load_jsonl_reports_path_and_lineno_across_all_scripts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad_json = root / "bad_syntax.jsonl"
            bad_json.write_text('{"id": "ok"}\n{not valid json\n', encoding="utf-8")

            bad_type = root / "bad_type.jsonl"
            bad_type.write_text('{"id": "ok"}\n[1, 2, 3]\n', encoding="utf-8")

            wf_ns = load_wave_workflow_module(root)
            loaders = {
                "validate_enriched": validate_enriched.load_jsonl,
                "init_project": init_project.load_jsonl,
                "precheck_geometry_symbols": precheck_geometry_symbols.load_jsonl,
                "wave_workflow": wf_ns["load_jsonl"],
            }
            for name, loader in loaders.items():
                for bad_file in (bad_json, bad_type):
                    with self.subTest(loader=name, file=bad_file.name):
                        with self.assertRaises(ValueError) as ctx:
                            loader(bad_file)
                        msg = str(ctx.exception)
                        self.assertIn(str(bad_file), msg)
                        self.assertIn(":2", msg)

    def test_l12_zero_import_stdout_reconfigure_and_packaging_metadata(self) -> None:
        probe = (
            "import sys\n"
            f"sys.path.insert(0, {str(SKILL_SCRIPTS)!r})\n"
            f"sys.path.insert(0, {str(SKILL_EXAMPLES)!r})\n"
            "class GuardedStdout:\n"
            "    def __init__(self, inner): self._inner = inner\n"
            "    def reconfigure(self, *a, **kw):\n"
            "        raise AssertionError('sys.stdout.reconfigure called during import!')\n"
            "    def __getattr__(self, name): return getattr(self._inner, name)\n"
            "sys.stdout = GuardedStdout(sys.stdout)\n"
            "import validate_enriched, export_output, init_project, precheck_geometry_symbols, extract_raw_reference\n"
            "for m in (validate_enriched, export_output, init_project, precheck_geometry_symbols, extract_raw_reference):\n"
            "    assert getattr(m, 'SCRIPT_VERSION', None) == '1.2.0', m.__name__\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", probe],
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(proc.returncode, 0, f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
        with tempfile.TemporaryDirectory() as tmp:
            wf_ns = load_wave_workflow_module(Path(tmp))
            self.assertEqual(wf_ns["SCRIPT_VERSION"], "1.2.0")

        req_path = SKILL_ROOT / "requirements.txt"
        pyproject_path = SKILL_ROOT / "pyproject.toml"
        self.assertTrue(req_path.is_file())
        self.assertTrue(pyproject_path.is_file())
        self.assertIn("PyYAML>=6.0", req_path.read_text(encoding="utf-8"))

        pyproject_text = pyproject_path.read_text(encoding="utf-8")
        if sys.version_info >= (3, 11):
            import tomllib

            parsed = tomllib.loads(pyproject_text)
            proj = parsed["project"]
            self.assertEqual(proj["version"], "1.2.0")
            self.assertEqual(proj["requires-python"], ">=3.9")
            self.assertIn("PyYAML>=6.0", proj["dependencies"])
        else:
            self.assertIn('version = "1.2.0"', pyproject_text)
            self.assertIn('requires-python = ">=3.9"', pyproject_text)
            self.assertIn("PyYAML>=6.0", pyproject_text)


# =============================================================================
# Component 5: Reference Extractor (`examples/extract_raw_reference.py`) E1-E8
# =============================================================================


class TestExtractRawReferenceRegressions(unittest.TestCase):
    def test_e1_strip_details_blocks_case_insensitive_prefix_and_unclosed_warning(self) -> None:
        LineItem = extract_raw_reference.LineItem
        items = [
            LineItem("c1", 1, 1, "![](c1/images/page_1_img_1.jpg) <DETAILS open><summary>bar</summary>忽略内容</DETAILS>"),
            LineItem("c1", 2, 1, "保留前缀 <details open>多行忽略"),
            LineItem("c1", 3, 1, "仍然在内部</details> 尾部保留"),
        ]
        stderr_buf = io.StringIO()
        with contextlib.redirect_stderr(stderr_buf):
            stream = extract_raw_reference.strip_details_blocks(items)
        self.assertEqual(stderr_buf.getvalue(), "")
        texts = [it.text for it in stream.items]
        self.assertEqual(texts[0], "![](c1/images/page_1_img_1.jpg)")
        self.assertEqual(texts[1], "保留前缀")
        self.assertEqual(texts[2], "尾部保留")
        self.assertEqual(stream.image_summaries.get(("c1", 1, "c1/images/page_1_img_1.jpg")), "bar")

        # Unclosed <details> must emit warning to stderr
        unclosed_items = [
            LineItem("c1", 10, 1, "正常行"),
            LineItem("c1", 11, 1, "<details open>永远未闭合"),
        ]
        stderr_unclosed = io.StringIO()
        with contextlib.redirect_stderr(stderr_unclosed):
            extract_raw_reference.strip_details_blocks(unclosed_items)
        self.assertIn("Unclosed <details>", stderr_unclosed.getvalue())

    def test_e2_missing_body_start_marker_raises_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            md1 = root / "part1.md"
            md1.write_text("# 目录\n第一章 仅目录无正文标题\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Body start marker not found"):
                extract_raw_reference.load_and_stitch_chunks([("上_001_256", md1)])

            md2 = root / "part2.md"
            md2.write_text("# 目录\n第二十六章 错误格式\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Body start marker not found"):
                extract_raw_reference.load_and_stitch_chunks([("下_001_200", md2)])

    def test_e3_chapter_beyond_40_resets_context_without_folding_into_ch40(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            md_path = root / "tail.md"
            md_path.write_text(
                "\n".join(
                    [
                        "# 第四十章 测试末章",
                        "例 1 第四十章合法例题，求 2+3 的值。",
                        "## 解析",
                        "2+3=5。",
                        "# 第四十一章 越界新增章",
                        "例 1 第四十一章越界例题，不应混入第四十章。",
                        "## 解析",
                        "越界解析。",
                        "## 真题重现",
                        "1. 第四十一章越界真题，不应混入第四十章。",
                        "## 参考答案",
                        "1. 越界答案。",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            stderr_buf = io.StringIO()
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(stderr_buf):
                extract_raw_reference.extract_all(
                    root_dir=root,
                    staging_dir=root / "staging",
                    taxonomy_path=TAXONOMY_TEMPLATE,
                    chunks=[("上_257_313", md_path)],
                )
            self.assertIn("41", stderr_buf.getvalue())
            ch40_recs = validate_enriched.load_jsonl(root / "staging/ch40_raw.jsonl")
            self.assertEqual(len(ch40_recs), 1)
            self.assertIn("第四十章合法例题", ch40_recs[0]["question"])
            self.assertNotIn("第四十一章", ch40_recs[0]["question"])

    def test_e4_taxonomy_mapper_chapter_mapping_missing_book_chapters_and_default_domain(self) -> None:
        tpl_tax = extract_raw_reference.load_taxonomy(TAXONOMY_TEMPLATE)
        mapper_tpl = extract_raw_reference.TaxonomyMapper(tpl_tax)
        tags_ch2 = mapper_tpl.get_rule_tags(2, "", "求三角形面积。", ["a.jpg"], [])
        self.assertEqual(tags_ch2["domain"], "几何")
        self.assertEqual(tags_ch2["candidate_topics"], ["三角形比例与等积模型", "规则与格点直线面积"])

        # Custom taxonomy without `book_chapters` key and without `"计算"` domain
        custom_tax = {
            "domains": [{"name": "代数"}, {"name": "概率"}],
            "chapter_mapping": {
                "2": {"domain": "概率", "candidate_topics": ["期望"]},
            },
            "topics": {
                "代数": [{"name": "函数"}],
                "概率": [{"name": "期望"}],
            },
            "format": [{"name": "解答题", "regex_hints": []}],
        }
        mapper_custom = extract_raw_reference.TaxonomyMapper(custom_tax)
        self.assertEqual(mapper_custom.default_domain, "代数")
        self.assertEqual(mapper_custom.get_rule_tags(2, "", "抛硬币求期望。", [], [])["domain"], "概率")
        self.assertEqual(mapper_custom.get_rule_tags(2, "", "抛硬币求期望。", [], [])["candidate_topics"], ["期望"])
        self.assertEqual(mapper_custom.get_rule_tags(99, "", "未知章节默认回退。", [], [])["domain"], "代数")

    def test_e5_e6_clean_question_return_annotation_and_visual_hint(self) -> None:
        hints = typing.get_type_hints(extract_raw_reference.clean_question_and_collect_images)
        ret_hint = hints["return"]
        self.assertEqual(typing.get_origin(ret_hint), tuple)
        self.assertEqual(len(typing.get_args(ret_hint)), 6)

        item = extract_raw_reference.LineItem("c1", 1, 1, "例 1 求面积。(2018年希望杯复赛)")
        res = extract_raw_reference.clean_question_and_collect_images([item], {}, "example")
        self.assertEqual(len(res), 6)

        # Verify visual_hint outputs cleanly and no duplicate dead `flowchart` branch exists in AST
        tpl_tax = extract_raw_reference.load_taxonomy(TAXONOMY_TEMPLATE)
        mapper = extract_raw_reference.TaxonomyMapper(tpl_tax)
        self.assertEqual(mapper.get_rule_tags(1, "", "纯算式计算", [], [])["visual_hint"], "纯文字")
        self.assertEqual(mapper.get_rule_tags(1, "", "看图统计", ["p.jpg"], ["bar"])["visual_hint"], "统计与数据表")
        self.assertEqual(mapper.get_rule_tags(1, "", "求正方形面积", ["p.jpg"], [])["visual_hint"], "几何图形")
        self.assertEqual(mapper.get_rule_tags(1, "", "填入九宫格", ["p.jpg"], [])["visual_hint"], "数阵与棋盘")
        self.assertEqual(mapper.get_rule_tags(1, "", "按流程走路线", ["p.jpg"], ["flowchart"])["visual_hint"], "示意图与路线图")
        self.assertEqual(mapper.get_rule_tags(1, "", "按流程走路线", ["p.jpg"], [])["visual_hint"], "示意图与路线图")

        src = (SKILL_EXAMPLES / "extract_raw_reference.py").read_text(encoding="utf-8")
        self.assertNotIn('"flowchart"', src)

    def test_e7_is_competition_paren_preserves_math_conditions_strips_citations(self) -> None:
        self.assertFalse(extract_raw_reference.is_competition_paren("每人只能参加初赛和复赛中的一项"))
        self.assertFalse(extract_raw_reference.is_competition_paren("进入决赛的共8人"))
        self.assertFalse(extract_raw_reference.is_competition_paren("A卷和B卷题目不同"))

        kept_text, kept_stripped = extract_raw_reference.strip_competition_sources(
            ["某班有30人报名比赛（每人只能参加初赛和复赛中的一项）"]
        )
        self.assertIn("每人只能参加初赛和复赛中的一项", kept_text)
        self.assertEqual(kept_stripped, [])

        self.assertTrue(extract_raw_reference.is_competition_paren("2018年希望杯复赛"))
        self.assertTrue(extract_raw_reference.is_competition_paren("2019年迎春杯初赛或复赛真题"))
        clean_text, stripped = extract_raw_reference.strip_competition_sources(
            ["求下列算式的结果。(2018年希望杯复赛)"]
        )
        self.assertEqual(clean_text, "求下列算式的结果。")
        self.assertEqual(stripped, ["(2018年希望杯复赛)"])

    def test_e8_detect_default_root_dir_and_cli_help(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orig_cwd = Path.cwd()
            try:
                tmp_dir = Path(tmp)
                # 1. Empty cwd falls back to script grandparent (SKILL_ROOT)
                os.chdir(tmp_dir)
                self.assertEqual(
                    extract_raw_reference.detect_default_root_dir().resolve(),
                    SKILL_ROOT.resolve(),
                )
                # 2. cwd with staging/ is detected
                (tmp_dir / "staging").mkdir()
                self.assertEqual(
                    extract_raw_reference.detect_default_root_dir().resolve(),
                    tmp_dir.resolve(),
                )
                # 3. cwd with taxonomy.yaml only is detected
                (tmp_dir / "staging").rmdir()
                (tmp_dir / "taxonomy.yaml").write_text("domains: []\n", encoding="utf-8")
                self.assertEqual(
                    extract_raw_reference.detect_default_root_dir().resolve(),
                    tmp_dir.resolve(),
                )
            finally:
                os.chdir(orig_cwd)

        proc = subprocess.run(
            [sys.executable, str(SKILL_EXAMPLES / "extract_raw_reference.py"), "--help"],
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("--root-dir", proc.stdout)


# =============================================================================
# Round-2 Component Regressions (M1-M3, M6-M7, L1-L5, L11-L15, L17-L18)
# =============================================================================


class TestRound2ComponentRegressions(unittest.TestCase):
    def test_r2_m1_extract_raw_decimal_lines_do_not_split_zhenti_or_answers(self) -> None:
        LineItem = extract_raw_reference.LineItem
        zhenti_items = [
            LineItem("c1", 1, 1, "1. 有一根绳子，"),
            LineItem("c1", 2, 1, "2.5 米长的绳子剪去一半后还剩多少米？"),
            LineItem("c1", 3, 1, "2. 第二道真正的题目，求 3+4 的值。"),
            LineItem("c1", 4, 1, "3．5 千克苹果分给同学，"),
            LineItem("c1", 5, 1, "3．第三道全角句点题目，求 5+6 的值。"),
        ]
        parsed_q, max_q = extract_raw_reference.parse_zhenti_block(zhenti_items, {})
        self.assertEqual(max_q, 3)
        self.assertEqual(sorted(parsed_q.keys()), [1, 2, 3])
        self.assertIn("2.5 米长的绳子", parsed_q[1]["question"])
        self.assertTrue(parsed_q[2]["question"].startswith("第二道真正的题目"), parsed_q[2]["question"])
        self.assertIn("3．5 千克苹果", parsed_q[2]["question"])
        self.assertTrue(parsed_q[3]["question"].startswith("第三道全角句点题目"), parsed_q[3]["question"])

        ans_items = [
            LineItem("c1", 10, 2, "1. 第一题解析："),
            LineItem("c1", 11, 2, "2.5 ÷ 2 = 1.25（米）。"),
            LineItem("c1", 12, 2, "2. 3+4=7。"),
        ]
        parsed_a = extract_raw_reference.parse_reference_answers(ans_items)
        self.assertEqual(sorted(parsed_a.keys()), [1, 2])
        self.assertIn("2.5 ÷ 2 = 1.25", parsed_a[1][0])
        self.assertEqual(parsed_a[2][0], "3+4=7。")

    def test_r2_m2_strip_competition_sources_preserves_conditions_and_strips_citations(self) -> None:
        preserved_cases = [
            "若干队伍参赛（只有甲队参加决赛）",
            "本次测验分两套试卷（A卷10题）",
            "数学评分规则如下（共10题，答对得5分）",
        ]
        for line in preserved_cases:
            with self.subTest(preserved=line):
                cleaned, stripped = extract_raw_reference.strip_competition_sources([line])
                self.assertEqual(cleaned, line)
                self.assertEqual(stripped, [])

        stripped_cases = [
            ("求图形的面积。(2018年希望杯复赛)", "求图形的面积。", ["(2018年希望杯复赛)"]),
            ("求阴影部分周长。(第12届华杯赛决赛A卷)", "求阴影部分周长。", ["(第12届华杯赛决赛A卷)"]),
            ("求长方体的体积。(某市数学竞赛初赛)", "求长方体的体积。", ["(某市数学竞赛初赛)"]),
        ]
        for line, expected_text, expected_stripped in stripped_cases:
            with self.subTest(stripped=line):
                cleaned, stripped = extract_raw_reference.strip_competition_sources([line])
                self.assertEqual(cleaned, expected_text)
                self.assertEqual(stripped, expected_stripped)

    def test_r2_m3_cross_platform_pure_lf_across_all_pipeline_writers(self) -> None:
        def _assert_pure_lf(path: Path) -> None:
            raw_bytes = path.read_bytes()
            self.assertIn(b"\n", raw_bytes, f"Expected LF newline in {path}")
            self.assertNotIn(b"\r", raw_bytes, f"Unexpected CR/CRLF found in {path}")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. extract_raw_reference (ch01_raw.jsonl, extract_report.json, equation_table_index.json)
            md_path = root / "sample.md"
            with md_path.open("w", encoding="utf-8", newline="\n") as f:
                f.write(
                    "# 第一章 纯LF测试\n"
                    "例 1 计算 1+2 的值，写出完整步骤。\n"
                    "## 解析\n"
                    "1+2=3。\n"
                    "例 2 计算 3+4 的值，写出完整步骤。\n"
                    "## 解析\n"
                    "3+4=7。\n"
                )
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                extract_raw_reference.extract_all(
                    root_dir=root,
                    staging_dir=root / "staging",
                    taxonomy_path=TAXONOMY_TEMPLATE,
                    chunks=[("上_257_313", md_path)],
                )
            _assert_pure_lf(root / "staging/ch01_raw.jsonl")
            _assert_pure_lf(root / "staging/extract_report.json")
            _assert_pure_lf(root / "staging/equation_table_index.json")

            # 2. precheck_geometry_symbols (atomic_write_json & ch01_symbol_audit.json)
            precheck_geometry_symbols.process_chapter(1, root / "staging", root / "staging/symbol_audit")
            _assert_pure_lf(root / "staging/symbol_audit/ch01_symbol_audit.json")

            # 3. init_project (atomic_write_json & render_runbook even from CRLF template)
            init_json = root / "staging/init_lf_check.json"
            init_project.atomic_write_json(init_json, {"hello": "world", "items": [1, 2]})
            _assert_pure_lf(init_json)
            crlf_tpl = root / "runbook_crlf.md"
            crlf_tpl.write_bytes(b"# {{BOOK_NAME}}\r\nRoot: {{WORKSPACE_ROOT}}\r\n")
            rendered_rb = root / "PIPELINE_RUNBOOK.md"
            init_project.render_runbook(crlf_tpl, rendered_rb, book_name="LF测试", root_dir=root, force=True)
            _assert_pure_lf(rendered_rb)

            # 4. validate_enriched (ch01_enriched.jsonl, ch01_ocr_fixes.md, ch01_audit_report.md)
            raw_recs = validate_enriched.load_jsonl(root / "staging/ch01_raw.jsonl")
            enr1 = make_clean_enriched_from_raw(raw_recs[0])
            enr2 = make_enriched_record(
                qid=raw_recs[1]["id"],
                chapter=1,
                chapter_title=raw_recs[1]["chapter_title"],
                question=raw_recs[1]["question"],
                source_images=[],
                book_solution_hint=raw_recs[1]["book_solution_hint"],
                status="flagged",
                solvable=False,
                flag_reason="测试隔离纯LF输出",
            )
            write_jsonl(root / "staging/enriched/shards/ch01_p1.jsonl", [enr1, enr2])
            spec = validate_enriched.load_taxonomy(TAXONOMY_TEMPLATE)
            recs, errs = validate_enriched.validate_chapter(
                1, staging_dir=root / "staging", spec=spec, root_dir=root, merge_shards=True
            )
            self.assertEqual(errs, [])
            fixes_md, audit_md = validate_enriched.generate_reports(1, recs, root / "reports")
            _assert_pure_lf(root / "staging/enriched/ch01_enriched.jsonl")
            _assert_pure_lf(fixes_md)
            _assert_pure_lf(audit_md)

            # 5. export_output (output & flagged problems.jsonl + md/*.md)
            export_output.export_chapter_split(
                1, root, root / "staging", root / "output", root / "flagged", TAXONOMY_TEMPLATE
            )
            out_dir = next((root / "output").glob("ch01_*"))
            flg_dir = next((root / "flagged").glob("ch01_*"))
            _assert_pure_lf(out_dir / "problems.jsonl")
            _assert_pure_lf(out_dir / "md/ch01_001.md")
            _assert_pure_lf(flg_dir / "problems.jsonl")
            _assert_pure_lf(flg_dir / "md/ch01_002.md")

            # 6. wave_workflow (save_wave_state + Phase 6 summary .md)
            (root / "taxonomy.yaml").write_text(TAXONOMY_TEMPLATE.read_text(encoding="utf-8"), encoding="utf-8")
            wf_ns = load_wave_workflow_module(
                root,
                args_override={
                    "root_dir": str(root),
                    "skill_scripts_dir": str(SKILL_SCRIPTS),
                    "chapters": [1],
                    "skip_completed": True,
                    "run_reviewer": False,
                },
            )
            wf_ns["save_wave_state"]({"version": 1, "pilot_completed": [], "empty_chapters": [], "chapters": {}, "waves": {}})
            _assert_pure_lf(root / "staging/wave_state.json")

            # Run Phase 6 via main() to verify summary markdown is pure LF
            wf_ns["resolve_python_bin"] = lambda: sys.executable
            inproc = {
                (SKILL_SCRIPTS / "precheck_geometry_symbols.py").resolve(): precheck_geometry_symbols.main,
                (SKILL_SCRIPTS / "validate_enriched.py").resolve(): validate_enriched.main,
                (SKILL_SCRIPTS / "export_output.py").resolve(): export_output.main,
            }

            def _inproc_cli(
                cmd: list[str], check: bool = True, timeout: float | None = None, env: dict[str, str] | None = None
            ) -> subprocess.CompletedProcess[str]:
                fn = inproc[Path(cmd[1]).resolve()]
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    rc = int(fn(cmd[2:]))
                return subprocess.CompletedProcess(cmd, rc, "", "")

            wf_ns["run_cli"] = _inproc_cli
            asyncio.run(wf_ns["main"]())
            _assert_pure_lf(root / "staging/wave_state.json")
            _assert_pure_lf(root / "reports/custom_01_summary.md")

    def test_r2_m6_precheck_geometry_symbols_per_chapter_fault_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "staging").mkdir(parents=True, exist_ok=True)
            with (root / "staging/ch01_raw.jsonl").open("w", encoding="utf-8", newline="\n") as f:
                f.write("{corrupted json\n")
            write_jsonl(
                root / "staging/ch02_raw.jsonl",
                [make_raw_record(qid="ch02_001", chapter=2, chapter_title="第二章 正常", question="求△ABC面积", book_solution_hint="△ABC面积为6")],
            )
            out_buf = io.StringIO()
            err_buf = io.StringIO()
            with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
                rc = precheck_geometry_symbols.main(["--root-dir", str(root), "--chapters", "1", "2"])
            self.assertEqual(rc, 1)
            self.assertIn("[ERROR] ch01:", err_buf.getvalue())
            self.assertIn("[FAILED] 1 chapter(s) failed precheck: ch01", err_buf.getvalue())
            audit2_path = root / "staging/symbol_audit/ch02_symbol_audit.json"
            self.assertTrue(audit2_path.is_file(), "ch02 must still be audited when ch01 fails")
            audit2 = json.loads(audit2_path.read_text(encoding="utf-8"))
            self.assertEqual(audit2["total_questions"], 1)

    def test_r2_m7_export_output_recovers_orphaned_backups_and_cleans_leftovers(self) -> None:
        # Case 1: Named backup .bak_ch05_*__ch05_几何测试 recovered even when new export fails validation
        with self.subTest(case="named_backup_recovery_on_validation_failure"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "output"
            bak_dir = out_dir / ".bak_ch05_abc123_0__ch05_几何测试"
            tmp_dir = out_dir / ".tmp_ch05_deadbeef"
            bak_dir.mkdir(parents=True, exist_ok=True)
            tmp_dir.mkdir(parents=True, exist_ok=True)
            (bak_dir / "problems.jsonl").write_text('{"id":"ch05_001"}\n', encoding="utf-8")
            (tmp_dir / "partial.tmp").write_text("junk", encoding="utf-8")

            err_buf = io.StringIO()
            with contextlib.redirect_stderr(err_buf):
                with self.assertRaises(FileNotFoundError):
                    export_output.export_chapter_split(
                        5, root, root / "staging", out_dir, root / "flagged", TAXONOMY_TEMPLATE
                    )
            restored = out_dir / "ch05_几何测试"
            self.assertTrue(restored.is_dir())
            self.assertIn("ch05_001", (restored / "problems.jsonl").read_text(encoding="utf-8"))
            self.assertFalse(bak_dir.exists())
            self.assertFalse(tmp_dir.exists())
            self.assertIn("[RECOVER] ch05:", err_buf.getvalue())

        # Case 2: Legacy .bak_ch05_* without __ch05_ marker -> ch05_recovered, older backup pruned
        with self.subTest(case="legacy_backup_recovery"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "output"
            old_bak = out_dir / ".bak_ch05_old_0"
            new_bak = out_dir / ".bak_ch05_new_0"
            old_bak.mkdir(parents=True, exist_ok=True)
            new_bak.mkdir(parents=True, exist_ok=True)
            (old_bak / "problems.jsonl").write_text('{"version":"old"}\n', encoding="utf-8")
            (new_bak / "problems.jsonl").write_text('{"version":"new"}\n', encoding="utf-8")
            os.utime(old_bak, ns=(1_000_000_000, 1_000_000_000))
            os.utime(new_bak, ns=(2_000_000_000, 2_000_000_000))

            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(FileNotFoundError):
                    export_output.export_chapter_split(
                        5, root, root / "staging", out_dir, root / "flagged", TAXONOMY_TEMPLATE
                    )
            recovered = out_dir / "ch05_recovered"
            self.assertTrue(recovered.is_dir())
            self.assertIn("new", (recovered / "problems.jsonl").read_text(encoding="utf-8"))
            self.assertFalse(old_bak.exists())
            self.assertFalse(new_bak.exists())

        # Case 3: Normal ch05_* already exists -> obsolete .bak_ch05_* & .tmp_ch05_* cleaned up
        with self.subTest(case="obsolete_backup_cleanup"), tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "output"
            normal_dir = out_dir / "ch05_正式目录"
            obs_bak = out_dir / ".bak_ch05_obs_0__ch05_旧目录"
            obs_tmp = out_dir / ".tmp_ch05_obs"
            for d in (normal_dir, obs_bak, obs_tmp):
                d.mkdir(parents=True, exist_ok=True)
            (normal_dir / "problems.jsonl").write_text('{"version":"live"}\n', encoding="utf-8")

            with self.assertRaises(FileNotFoundError):
                export_output.export_chapter_split(
                    5, root, root / "staging", out_dir, root / "flagged", TAXONOMY_TEMPLATE
                )
            self.assertTrue(normal_dir.is_dir())
            self.assertIn("live", (normal_dir / "problems.jsonl").read_text(encoding="utf-8"))
            self.assertFalse(obs_bak.exists())
            self.assertFalse(obs_tmp.exists())

    def test_r2_l1_check_latex_balanced_adjacent_and_escaped_delimiters(self) -> None:
        check = extract_raw_reference.check_latex_balanced
        for balanced in ("$a$$b$", "$$x+1$$", "$$a$$$b$", r"售价 \$5 与 $x=1$", r"$a\\$", ""):
            with self.subTest(balanced=balanced):
                self.assertTrue(check(balanced))
        for unbalanced in ("$$x+1$", "$a+b", "$$x+1", "$a$$b", r"\$a$"):
            with self.subTest(unbalanced=unbalanced):
                self.assertFalse(check(unbalanced))

    def test_r2_l2_l4_taxonomy_float_and_structural_validation_and_mapper_warning(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_tax = yaml.safe_load(TAXONOMY_TEMPLATE.read_text(encoding="utf-8"))

            # L2: Unquoted YAML float 4.10 -> 4.1 rejected by validate_enriched.load_taxonomy
            float_tax_path = root / "tax_float.yaml"
            with float_tax_path.open("w", encoding="utf-8", newline="\n") as f:
                f.write(
                    "domains:\n  - name: 计算\n"
                    "topics:\n  计算:\n    - name: 小数运算\n      chapters: [4.10]\n"
                    "methods:\n  - name: 凑整\n"
                    "difficulty:\n  - level: 1\n    name: 基础\n"
                    "visual:\n  - name: 纯文字\n"
                    "format:\n  - name: 计算题\n"
                )
            with self.assertRaisesRegex(ValueError, "float"):
                validate_enriched.load_taxonomy(float_tax_path)

            # L2: extract_raw_reference.TaxonomyMapper warns on float chapter entries
            float_tax_data = extract_raw_reference.load_taxonomy(float_tax_path)
            err_mapper = io.StringIO()
            with contextlib.redirect_stderr(err_mapper):
                extract_raw_reference.TaxonomyMapper(float_tax_data)
            self.assertIn("[WARN]", err_mapper.getvalue())
            self.assertIn("float chapter entry", err_mapper.getvalue())

            # L4: Missing required top-level key raises clear ValueError
            missing_key_tax = {k: v for k, v in base_tax.items() if k != "format"}
            missing_tax_path = root / "tax_missing.yaml"
            with missing_tax_path.open("w", encoding="utf-8", newline="\n") as f:
                yaml.safe_dump(missing_key_tax, f, allow_unicode=True)
            with self.assertRaisesRegex(ValueError, "missing required top-level key"):
                validate_enriched.load_taxonomy(missing_tax_path)

            # L4: CLI validate_enriched.main exits 1 cleanly without bare KeyError traceback
            raw1 = make_raw_record(qid="ch01_001", chapter=1, source_images=[])
            write_jsonl(root / "staging/ch01_raw.jsonl", [raw1])
            write_jsonl(root / "staging/enriched/ch01_enriched.jsonl", [make_clean_enriched_from_raw(raw1)])
            err_cli = io.StringIO()
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err_cli):
                rc = validate_enriched.main(
                    ["--root-dir", str(root), "--chapters", "1", "--taxonomy", str(missing_tax_path)]
                )
            self.assertEqual(rc, 1)
            self.assertIn("[ERROR] Failed to load taxonomy", err_cli.getvalue())
            self.assertNotIn("Traceback", err_cli.getvalue())

    def test_r2_l3_out_of_range_chapter_files_skipped_with_warnings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_jsonl(root / "staging/ch0_raw.jsonl", [{"id": "ch00_001", "source_images": []}])
            write_jsonl(root / "staging/ch01_raw.jsonl", [{"id": "ch01_001", "source_images": []}])
            write_jsonl(root / "staging/ch100_raw.jsonl", [{"id": "ch100_001", "source_images": []}])

            err_init = io.StringIO()
            with contextlib.redirect_stderr(err_init):
                plan = init_project.plan_waves(root, book_name="RangeTest", force=True)
            self.assertEqual(plan["waves"], {"1": [1]})
            self.assertIn("ch0_raw.jsonl", err_init.getvalue())
            self.assertIn("ch100_raw.jsonl", err_init.getvalue())

            err_pre = io.StringIO()
            with contextlib.redirect_stderr(err_pre):
                discovered = precheck_geometry_symbols.discover_chapters(root / "staging")
            self.assertEqual(discovered, [1])
            self.assertIn("ch0_raw.jsonl", err_pre.getvalue())
            self.assertIn("ch100_raw.jsonl", err_pre.getvalue())

            wf_logs: list[str] = []
            wf_ns = load_wave_workflow_module(root, log_sink=wf_logs)
            waves_map, empties = wf_ns["plan_balanced_waves"](root / "staging")
            self.assertEqual(waves_map, {1: [1]})
            self.assertEqual(empties, [])
            joined_logs = "\n".join(wf_logs)
            self.assertIn("ch0_raw.jsonl", joined_logs)
            self.assertIn("ch100_raw.jsonl", joined_logs)

    def test_r2_l5_utf8_bom_jsonl_parsed_across_all_four_loaders(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bom_jsonl = root / "bom_records.jsonl"
            payload = (
                b"\xef\xbb\xbf"
                + (json.dumps({"id": "ch01_001", "question": "带BOM题干"}, ensure_ascii=False) + "\n").encode("utf-8")
            )
            bom_jsonl.write_bytes(payload)

            wf_ns = load_wave_workflow_module(root)
            loaders = {
                "validate_enriched": validate_enriched.load_jsonl,
                "precheck_geometry_symbols": precheck_geometry_symbols.load_jsonl,
                "init_project": init_project.load_jsonl,
                "wave_workflow": wf_ns["load_jsonl"],
            }
            for name, loader in loaders.items():
                with self.subTest(loader=name):
                    recs = loader(bom_jsonl)
                    self.assertEqual(recs, [{"id": "ch01_001", "question": "带BOM题干"}])

            # Also verify BOM-prefixed taxonomy.yaml loads cleanly
            bom_tax = root / "bom_taxonomy.yaml"
            bom_tax.write_bytes(b"\xef\xbb\xbf" + TAXONOMY_TEMPLATE.read_bytes())
            spec = validate_enriched.load_taxonomy(bom_tax)
            self.assertIn("几何", spec.domains)

    def test_r2_l11_stray_shard_ignored_with_warning_in_validate_and_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(qid="ch03_001", chapter=3, chapter_title="第三章 杂散分片", question="计算 1 + 1。", source_images=[])
            raw2 = make_raw_record(qid="ch03_002", chapter=3, chapter_title="第三章 杂散分片", question="计算 2 + 2。", source_images=[])
            write_jsonl(root / "staging/ch03_raw.jsonl", [raw1, raw2])
            write_jsonl(root / "staging/enriched/shards/ch03_p1.jsonl", [make_clean_enriched_from_raw(raw1)])
            write_jsonl(root / "staging/enriched/shards/ch03_p2.jsonl", [make_clean_enriched_from_raw(raw2)])
            # Stray shard with duplicate ID ch03_001 must be ignored (with [WARN]), not merged!
            write_jsonl(root / "staging/enriched/shards/ch03_p1_fix.jsonl", [make_clean_enriched_from_raw(raw1)])

            spec = validate_enriched.load_taxonomy(TAXONOMY_TEMPLATE)
            err_val = io.StringIO()
            with contextlib.redirect_stderr(err_val):
                recs, errs = validate_enriched.validate_chapter(
                    3, staging_dir=root / "staging", spec=spec, root_dir=root, merge_shards=True
                )
            self.assertEqual(errs, [])
            self.assertEqual([r["id"] for r in recs], ["ch03_001", "ch03_002"])
            self.assertIn("[WARN]", err_val.getvalue())
            self.assertIn("ch03_p1_fix.jsonl", err_val.getvalue())

            err_exp = io.StringIO()
            with contextlib.redirect_stderr(err_exp):
                export_output.export_chapter_split(
                    3, root, root / "staging", root / "output", root / "flagged", TAXONOMY_TEMPLATE, merge_shards=False
                )
            self.assertIn("[WARN]", err_exp.getvalue())
            self.assertIn("ch03_p1_fix.jsonl", err_exp.getvalue())
            out_dir = next((root / "output").glob("ch03_*"))
            self.assertEqual(len(validate_enriched.load_jsonl(out_dir / "problems.jsonl")), 2)

    def test_r2_l12_export_output_detects_stale_enriched_with_identical_mtime_ns(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw1 = make_raw_record(qid="ch01_001", chapter=1, chapter_title="第一章 内容漂移", question="原始题干", source_images=[])
            write_jsonl(root / "staging/ch01_raw.jsonl", [raw1])
            old_enr = make_clean_enriched_from_raw(raw1)
            new_enr = make_enriched_record(
                qid="ch01_001",
                chapter=1,
                chapter_title=raw1["chapter_title"],
                question="分片已更新题干",
                source_images=[],
                book_solution_hint=raw1["book_solution_hint"],
                status="auto_fixed",
                original_question=raw1["question"],
                fix_reason="同时间戳漂移测试",
            )
            enr_path = root / "staging/enriched/ch01_enriched.jsonl"
            shard_path = root / "staging/enriched/shards/ch01_p1.jsonl"
            write_jsonl(enr_path, [old_enr])
            write_jsonl(shard_path, [new_enr])

            # Force IDENTICAL mtime_ns on enriched and shard files
            shared_ns = enr_path.stat().st_mtime_ns
            os.utime(enr_path, ns=(shared_ns, shared_ns))
            os.utime(shard_path, ns=(shared_ns, shared_ns))
            self.assertEqual(enr_path.stat().st_mtime_ns, shard_path.stat().st_mtime_ns)

            with self.assertRaisesRegex(ValueError, "out of sync with shard file"):
                export_output.export_chapter_split(
                    1,
                    root,
                    root / "staging",
                    root / "output",
                    root / "flagged",
                    TAXONOMY_TEMPLATE,
                    skip_validate=False,
                    merge_shards=False,
                )

    def test_r2_l13_precheck_audit_record_defensive_value_errors(self) -> None:
        with self.assertRaisesRegex(ValueError, "book_solution_hint"):
            precheck_geometry_symbols.audit_record(
                {"id": "ch01_001", "question": "求值", "book_solution_hint": 123}
            )
        with self.assertRaisesRegex(ValueError, "'id'"):
            precheck_geometry_symbols.audit_record({"question": "求值", "book_solution_hint": ""})
        with self.assertRaisesRegex(ValueError, "question"):
            precheck_geometry_symbols.audit_record(
                {"id": "ch01_001", "question": ["bad"], "book_solution_hint": ""}
            )
        # None book_solution_hint normalizes cleanly
        res = precheck_geometry_symbols.audit_record(
            {"id": "ch01_001", "question": "在△ABC中求面积", "book_solution_hint": None}
        )
        self.assertFalse(res["has_solution_hint"])

    def test_r2_l14_l15_extract_img_paths_parens_angle_brackets_and_atomic_lf_no_tmp(self) -> None:
        line = "见图 ![](images/fig(1).jpg) 和 ![](<images/fig (1).jpg>)。"
        self.assertEqual(
            extract_raw_reference.extract_img_paths(line),
            ["images/fig(1).jpg", "images/fig (1).jpg"],
        )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            md_path = root / "parens.md"
            with md_path.open("w", encoding="utf-8", newline="\n") as f:
                f.write(
                    "# 第一章 图片路径测试\n"
                    "例 1 如图 ![](images/fig(1).jpg) 与 ![](<images/fig (1).jpg>)，求面积。\n"
                    "## 解析\n"
                    "面积为 10。\n"
                )
            stitched, all_imgs = extract_raw_reference.load_and_stitch_chunks([("上_257_313", md_path)])
            self.assertIn("上_257_313/images/fig(1).jpg", all_imgs)
            self.assertIn("上_257_313/images/fig (1).jpg", all_imgs)
            joined = "\n".join(it.text for it in stitched)
            self.assertIn("![](上_257_313/images/fig(1).jpg)", joined)
            self.assertIn("![](<上_257_313/images/fig (1).jpg>)", joined)

            # L15: atomic_write_text writes pure LF and leaves zero .tmp files
            target_file = root / "staging/atomic_test.txt"
            extract_raw_reference.atomic_write_text(target_file, "line1\r\nline2\n")
            self.assertEqual(target_file.read_bytes(), b"line1\nline2\n")
            self.assertEqual(list(target_file.parent.glob("*.tmp")), [])

            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                extract_raw_reference.extract_all(
                    root_dir=root,
                    staging_dir=root / "staging",
                    taxonomy_path=TAXONOMY_TEMPLATE,
                    chunks=[("上_257_313", md_path)],
                )
            self.assertEqual(list((root / "staging").glob("*.tmp")), [])

    def test_r2_l17_readme_no_dangling_deleted_doc_reference(self) -> None:
        readme_text = (SKILL_ROOT / "README.md").read_text(encoding="utf-8")
        self.assertNotIn("resume_and_interview_guide.md", readme_text)

    def test_r2_l18_python39_ast_compat_and_zero_write_text_newline(self) -> None:
        py_files = sorted(list(SKILL_SCRIPTS.glob("*.py")) + list(SKILL_EXAMPLES.glob("*.py")))
        self.assertGreaterEqual(len(py_files), 6)
        for py_file in py_files:
            src = py_file.read_text(encoding="utf-8")
            tree = ast.parse(src, filename=str(py_file), feature_version=(3, 9))
            for node in ast.walk(tree):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "write_text"
                ):
                    kw_names = [kw.arg for kw in node.keywords]
                    self.assertNotIn(
                        "newline",
                        kw_names,
                        f"{py_file}:{node.lineno} uses Path.write_text(..., newline=...) which breaks Python 3.9",
                    )


if __name__ == "__main__":
    unittest.main()
