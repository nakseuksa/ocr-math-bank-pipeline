# ocr-math-bank-pipeline

**Reconstruct OCR-digitized math textbooks, workbooks and exam collections into a self-contained, multi-dimensionally tagged, solvability-verified question bank.**

把 OCR 识别后的数学教辅 / 题集（Markdown + 切图）通过 **三段式流水线 + 多模型对抗验收**，重构为每章自包含、可直接用于训练 / 测评 / 检索的纯净题库（`problems.jsonl` + 每题 `.md` + `images/`）。

This repository is an **Agent Skill** package (deterministic scripts + SOP contracts + reference implementations), not the books themselves. It is meant to be loaded by an LLM agent harness (e.g. `SKILL.md` as the skill entry, scripts copied into a book workspace).

---

## Why

Naive OCR → LLM pipelines fail in predictable ways: the model silently rewrites upstream data, leaks answers/solutions into delivery, misreads geometry diagrams, and stalls on rate limits or auth expiry in long runs. This skill hard-codes a **deterministic-vs-probabilistic split**:

- **Deterministic floor**: read-only baseline, symbol/geometry precheck, strict JSON Schema + taxonomy validation, atomic checkpointing, export isolation.
- **Probabilistic layer**: `flash`-tier sharded enrichment, `pro`-tier adversarial review, agents confined to the contract.

## Pipeline at a glance

| Stage | Producer | Gate | Key artifacts |
| :-- | :-- | :-- | :-- |
| **0 Init & taxonomy** | Orchestrator | orthogonal 7-key vocabulary, no cross-volume mixing | `taxonomy.yaml`, `staging/waves.json` |
| **1 Extraction** | Worker (`flash`) | `test_extract_raw.py` + repro green; 0 lost problems / image bindings | `scripts/extract_raw.py`, `staging/chXX_raw.jsonl` |
| **2 Pilot 2 chapters** | `wave_workflow.py` | 1 image-light + 1 image-heavy chapter closed loop; `false_pass_count == 0` | `output/`, `flagged/`, `reports/` |
| **3 Multi-wave rollout** | `wave_workflow.py --wave N` | every wave `all_approved == true`; resumable | `output/`, `flagged/`, `reports/wave_<id>_summary.md` |
| **4 Victory audit** | Auditor (`pro`/`opus`) | count conservation `output + flagged == raw`, 0 broken images, 0 ghost dirs, all tests `rc=0` | `reports/victory_audit_report.md` |

Six non-negotiable rules (read-only baseline, pure stems, strict `flagged` isolation, 100%-proven OCR auto-fix with trace, no-repro-no-reject empirical review, atomic checkpointing + anti-timeout batching) are specified in [`SKILL.md`](./SKILL.md).

## Repository layout

```
SKILL.md                              # skill entry: rules, SOP roadmap, quick-start commands
requirements.txt                      # runtime Python dependencies (PyYAML>=6.0)
pyproject.toml                        # package metadata & Python >=3.9 declaration
references/
  architecture_and_sop.md             # full architecture & stage-by-stage SOP
  schema_and_contracts.md             # JSONL schema, 7-key tag contract, audit statuses
  stage1_extractor_guide.md           # how to write your own extract_raw.py + its tests
  lessons_learned.md                  # 429/401, sandbox, encoding, concurrency failure modes
docs/
  resume_and_interview_guide.md       # positioning / interview defence notes for this work
examples/
  extract_raw_reference.py            # reference Stage-1 extractor (answer & provenance stripping)
resources/
  taxonomy_template.yaml              # 7-key controlled vocabulary template
  runbook_template.md                 # per-book runbook template
scripts/
  init_project.py                     # scaffold workspace, copy scripts, plan balanced waves
  wave_workflow.py                    # multi-wave Stage 2-3 orchestrator (enrich → review → triage)
  precheck_geometry_symbols.py        # symbol/geometry hard-diff precheck
  validate_enriched.py                # shard merge + strict schema/purity validation + reports
  export_output.py                    # split export into output/ and flagged/
  test_skill_pipeline.py              # self-tests for the skill scripts
```

## Quick start

```powershell
# 0. run the built-in self-tests shipped with this skill repo
python scripts/test_skill_pipeline.py -v

# 1. scaffold a book workspace
python scripts/init_project.py --root <workspace> --book-name "<book>" \
    --copy-scripts --copy-taxonomy --copy-runbook

# 2. write and validate your book-specific Stage-1 extractor and workspace tests
#    (tests/test_extract_raw.py & tests/test_stage2_stage3.py are authored per book in <workspace>/tests/)
python scripts/extract_raw.py
python -m unittest tests/test_extract_raw.py tests/test_stage2_stage3.py -v

# 3. plan balanced waves (~250 problems per wave; pass --force to overwrite an existing staging/waves.json)
python scripts/init_project.py --root <workspace> --plan-waves --wave-target-qs 250

# 4. pilot two chapters, then roll out wave by wave
#    (invoked through the harness' workflow runner; see SKILL.md for the Args template)
```

Manual per-chapter chain:

```powershell
python scripts/precheck_geometry_symbols.py --chapters 27
python scripts/validate_enriched.py --chapters 27 --merge-shards
python scripts/export_output.py --chapters 27
# run book-specific workspace tests authored in Step 2 (or skill self-test: python scripts/test_skill_pipeline.py -v)
python -m unittest tests/test_extract_raw.py tests/test_stage2_stage3.py -v
```

## Delivery contract (short version)

- Numbering is neutral per chapter (`chXX_NNN`); no example/exercise distinction; no competition provenance parentheses.
- `output/` contains **stems only** — no answers, no solutions, no `<details>`, no markdown image syntax leftovers.
- `audit.status`: `pass` / `auto_fixed` → `output/`, `flagged` → `flagged/` (fully stripped from `output/`, empty dirs never created).
- `auto_fixed` requires `ocr_fixed: true`, `original_question`, and `fix_reason` (aggregated into `reports/chXX_ocr_fixes.md`).
- A reviewer's `REJECTED` verdict is only valid with a runnable, non-zero-exit repro script; otherwise it is re-judged `APPROVED`.

Full details: [`references/schema_and_contracts.md`](./references/schema_and_contracts.md).

## Requirements

Python 3.9+ (stdlib only for most scripts; `PyYAML>=6.0` for taxonomy loading, declared in [`requirements.txt`](./requirements.txt) and [`pyproject.toml`](./pyproject.toml) — install via `pip install -r requirements.txt`). The orchestrator targets an agent harness exposing a workflow runner with `flash` / `pro` model tiers, but the validation/export half of the pipeline is fully usable standalone.

## Status

Validated end-to-end on a 40-chapter, 1,711-problem math workbook collection: 100% count conservation, 0 broken image bindings, 0 ghost directories.

## License

[MIT](./LICENSE) © 2026 nakseuksa