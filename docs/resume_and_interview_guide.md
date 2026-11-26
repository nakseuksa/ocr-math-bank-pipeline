# `ocr-math-bank-pipeline` 简历包装与高阶面试防御指南

> **目标岗位定位**：资深 / 高阶 AI Agent 工程师（聚焦多智能体治理范式、成本-精度路由、确定性 vs 概率性分层、可观测与可回归架构）  
> **真实落地口径**：已在《明心数学资优生大题典》（40 章 1,711 题）全量跑通并完成终审门禁，直接供给下游 `shuati harness` 作为纯净评测与训练输入底座。  
> **使用提示**：文中的 **`[X]`** 占位符请打开书项目目录的 `reports/victory_audit_report.md` 与 `tests/regression/` 核对后填入真实统计数字。

---

## 一、 个人能力摘要 & 技术栈关键词行（与项目强呼应）

建议放在简历顶部“个人总结 / 专业技能”模块，提前锚定 **Agent 工程治理专家** 形象，避免被归类为“Prompt 调参”：

### 1. 个人能力摘要（2 选 1）

- **版本 A（偏 Agent 工程治理与 Harness 闭环）**  
  具备大型多模态 AI Agent 系统的工程化设计与长周期治理经验。擅长通过“**确定性脚本底座 + 概率性智能体**”分层解耦、非对称模型路由（Cost-Accuracy Routing）与**实证化对抗审查（Empirical Review）**解决大模型长链路运行中的幻觉、限流与退化难题；主导构建了从多模态语料清洗到 `shuati harness` 下游验证的端到端质量门禁体系。

- **版本 B（精炼 2 行版）**  
  深耕生产级 Multi-Agent 编排与 Agent Harness 工程化，聚焦长周期状态机容错、实证化代码/数据门禁（Repro-Driven Triage）及高纯度多模态评测语料基建，实现推理成本、吞吐与零污染交付的工程平衡。

### 2. 技术栈关键词行

> **Agent 架构与治理**：Multi-Agent Orchestration / 状态机与原子断点续跑 / 非对称模型路由（Flash/Pro/Opus） / 上下文压缩与预算治理 / Agent Skill 标准化封装  
> **工程质量与验证**：Contract-Driven（JSON Schema & YAML Taxonomy）/ Repro 实证门禁与回归资产沉淀 / 多模态图文一致性校验 / Python 符号与数值验算

---

## 二、 简历项目模块定稿（可直接复制）

### 方案 A：核心主打项目版（4 条精华 Bullet，推荐）

**项目名称：面向 `shuati harness` 的多模态数学题库重构与实证治理流水线（`ocr-math-bank-pipeline`）**  
**项目定位**：独立设计并开源的可复用 Agent Skill 工程基建，将高噪声 OCR 数学教辅重构为防泄露、可解性经严格实证的 AI-Ready 题库，作为自研 `shuati harness` 的核心纯净输入底座。

- **【确定性 × 概率性分层架构】** 设计三段式流水线（确定性抽取与符号预检 → 多智能体分片精标与对抗审查 → 严格隔离导出），将全量基线锁死为只读，通过前置符号汉明距离比对（[`precheck_geometry_symbols.py`](../scripts/precheck_geometry_symbols.py)）、7 维受控词表（[`taxonomy_template.yaml`](../resources/taxonomy_template.yaml)）及强 Schema 校验（[`validate_enriched.py`](../scripts/validate_enriched.py)）约束 Agent 仅在受控契约内进行语义与视觉推理，从结构上根除“模型静默改坏上游数据”的风险。
- **【非对称模型路由与“无 Repro 不挑刺”实证治理】** 自研多波次异步编排器（[`wave_workflow.py`](../scripts/wave_workflow.py)），以 `Flash` 并发分片施工（`<=25` 题/片，重图章降至 `20`）配合 `Pro` 串行对抗审查（`review_concurrency=1`）；首创 **Strict Empirical Triage** 门禁机制——Reviewer 驳回必须附带存在且确定非零退出的独立复现脚本（`tests/repro/repro_*.py`），无铁证驳回自动裁决为 `APPROVED`，修补至 `rc=0` 后永久沉淀入 `tests/regression/`，彻底消解多智能体互审中的“理论空谈”与无限修补死循环。
- **【长周期状态机与跨环境抗故障体系】** 针对长周期 Agent 作业易受 429 限流、~18 分钟 OAuth 401 过期及环境异构中断的问题，落地均衡波次调度（~250 题/波）、双重原子断点续跑（分片 ID 1:1 校验 + `tmp+fsync+os.replace` 更新 `wave_state.json`）、单单元 3~5 分钟批处理验算预算与波次间上下文压缩（`/compact`）；并实现纯标准库编排宿主对外部解释器的动态探测及 Windows 沙箱/UTF-8 编码容错。
- **【多模态质量防线与 `shuati harness` 纯净交付】** 建立“原书解析 + 几何对称性/像素采样 + Python 独立验算”多模态交叉验证防线（严禁因缺失原书答案或视觉阴影误判为不可解），并在导出阶段彻底剥离答案、解析与竞赛出处括号，防 `shuati harness` 评测数据泄露。在《明心数学》全书 **40 章 1,711 题**完成全量落地与 Victory Audit 终审，达成 **100% 题数守恒、0 断图、0 幽灵目录**，累计自动实证修复 **`[X]` 题** OCR 错漏、严格隔离 **`[X]` 题**真实残缺题并沉淀 **`[X]` 条**回归测试资产。

---

### 方案 B：紧凑版（若简历篇幅紧张，可压缩为 3 条）

- **分层解耦与多模型实证治理**：自研基于“确定性底座 + 概率性智能体”的三段式重构流水线，以 `Flash` 分片施工 + `Pro` 串行对抗审查控制成本与限流；建立**“无 Repro 脚本不挑刺”**铁律，将所有有效驳回转化为 `tests/repro/` 失败用例并修补沉淀至 `tests/regression/`，根治多 Agent 审查幻觉。
- **长周期抗故障与多模态防误判**：实现均衡波次调度、双重原子断点续跑（`wave_state.json` 原子替换 + 分片 ID 对齐）与 3~5 分钟单审查单元控时（防 429 与 OAuth 401 中断）；结合符号汉明距离预检与 Python 独立验算，规避视觉幻觉及无答案章节误隔离。
- **全量落地与 Harness 联动**：在《明心数学》**40 章 1,711 题**全量跑通并完成终审门禁，实现 **100% 题数守恒、0 断图、0 幽灵目录**（修复 `[X]` 题 OCR 错漏，隔离 `[X]` 题缺陷题），剥离解析与出处干扰后直接供给下游 `shuati harness` 进行纯净评测与训练。

---

## 三、 高阶面试官 Deep Dive 问答防御剧本（6 大必考追问）

### Q1：“底层调度用了现成的 Agent Skill/Workflow 运行时，哪些是你真正自己写的核心壁垒？”

- **核心答法（划清 Runtime 原语与自研治理层边界）**：
  1. 底层 Runtime 只提供了很薄的调度原语（`agent` / `parallel` / `pipeline`），就像 Asyncio 或 K8s 只管拉起任务；但面对 1,700+ 道重图数学题的长周期作业，裸跑原语在第 18 分钟就会死于 OAuth 401、429 级联失败或模型间互相扯皮。
  2. 真正决定系统能稳定全量交付的**工程治理层全是从零设计并手写的**：包括 [`wave_workflow.py`](../scripts/wave_workflow.py) 的多波次状态机、原子断点机制、Repro Triage 裁决逻辑，以及 [`precheck_geometry_symbols.py`](../scripts/precheck_geometry_symbols.py) / [`validate_enriched.py`](../scripts/validate_enriched.py) / [`export_output.py`](../scripts/export_output.py) 这一整套确定性门禁与闭环自测套件（[`test_skill_pipeline.py`](../scripts/test_skill_pipeline.py)）。
  3. **可迁移性**：如果今天要把这套架构迁到 **LangGraph / Temporal / 自研 Python Asyncio Orchestrator**，只需把底层的 `agent()` 调用适配器替换掉，整个状态机、契约校验和 Repro Triage 闭环可以无缝复用。

---

### Q2：“为什么敢定‘无 Repro 不挑刺’？如果 Reviewer 发现了一个真实 Bug 但没写出 Repro 怎么办？”

- **核心答法（举证责任倒置 + 精确率/召回率工程权衡）**：
  1. 在 Multi-Agent 对抗审查中，强模型（`Pro`）最致命的毛病不是“漏查”，而是**过度敏感和理论臆测**（挑剔风格、臆测极端情况）。如果不加约束，Review → Patch 会陷入高成本死循环，甚至改坏正确数据。
  2. 解法是将**“驳回精确率”和“缺陷召回率”拆开治理**：
     - **精确率靠硬实证**：驳回必须附带可执行脚本，且 Orchestrator 会先检查 `rp_path.is_file()`（防路径不存在导致 Python 返回 `rc=2` 被误当成 Repro 成功），确认 `rc != 0` 才派发 Patcher，保证 0 误杀、修完即沉淀回归集。
     - **召回率靠试点压测 + 确定性规则兜底**：全量前先跑 1 轻图 + 1 重图试点双章，要求 `auto_fixed`/`flagged` 100% 复核、`pass` 抽检 ~50% 且 `false_pass_count == 0`；同时把断图、出处残留、符号汉明距离异常等确定性规则全部下沉到 Python 脚本里必检，不依赖 LLM 嘴上提醒。

---

### Q3：“为什么不直接用最强模型端到端一次洗完，要搞 Stage 分层 + Flash/Pro 混合路由？”

- **核心答法（Attention 退化与 Token/限流经济学）**：
  1. **多模态上下文稀释**：单章重图几何题近百张图，一次塞进上下文必然触发注意力退化，且全用 `Pro/Opus` 成本和延迟不可接受；用 `Flash` 按 `<=20~25` 题分片做第一遍语义/视觉施工，性价比最高。
  2. **并发与限流物理限制**：`Pro` 并发一高就会撞 `429` 连坐整批失败，而单单元超过 ~18 分钟又会撞 OAuth `401`。因此把重活拆给 `Flash` 并发，把 `Pro` 降为 `review_concurrency=1` 串行且强制将校验 + Python 验算合并为 1 个批处理脚本控在 3~5 分钟内结束。
  3. **确定性隔离保护**：抽取（Stage 1）与导出（Stage 3）保持**确定性且幂等**，无论 Stage 2 重跑多少次，永远不会污染原始语料和交付目录。

---

### Q4：“怎么防止多模态大模型看图出现幻觉？能举一个具体实战案例吗？”

- **核心答法（详见 [`lessons_learned.md`](../references/lessons_learned.md)）**：
  1. **像素采样 + 对称性反证（`ch28_068` 案例）**：试点第 28 章 `ch28_068`（正八边形阴影题）中，`Flash` Enricher 看小图产生视觉幻觉，误判“左上角三角形漏涂阴影”，错标为 `flagged`。`Pro` Reviewer 编写独立 Repro 脚本，对原图四象限做 RGB 像素分布采样（偏差 `< 3.2%`）并结合几何旋转对称性与面积公式实锤推翻，修复后沉淀进 `tests/regression/`，并将该规则固化进 Prompt。
  2. **前置符号审计**：通过 [`precheck_geometry_symbols.py`](../scripts/precheck_geometry_symbols.py) 计算题干与解析中几何符号的汉明距离，提前抓出像 `△AQD` 误识为 `△AQP` 的单字母 OCR 错漏。
  3. **无答案章节兜底**：面对缺失原书参考答案的章节（如第 40 章末 15 题 `MISSING_SOLUTION_HINT`），硬性禁止偷懒标 `flagged`，强制要求 Agent 独立推导并用 Python 算术验算确认可解性。

---

### Q5：“下游接你的 `shuati harness`，为什么非要这么苛刻地剥离解析、出处括号和 `flagged` 隔离？”

- **核心答法（把数据基建价值拔高到 Harness 评测与训练可靠性）**：
  1. **防评测泄露（Leakage）**：原书的解析提示、`<details>` 或括号里的竞赛出处（如某届希望杯），会诱导模型通过记忆或 Shortcut 猜答案，而不是真实推理。Stage 3 强硬剥离解析、题号前缀和出处括号，只保留数学条件括号。
  2. **防不可解任务污染（Unreachable Tasks）**：缺图或图文自相矛盾的题如果混进 Harness，Agent 会在上面消耗大量无效多轮工具调用甚至产生幻觉，严重污染轨迹训练（Trajectory）和 Pass@k 指标。通过 `flagged` 物理级剥离，保证进入 `shuati harness` 的每道题都经受过可解性实证。
  3. **幽灵文件防御与幂等性**：重跑导出前主动清理旧章节目录（`_remove_stale_chapter_dirs`），确保下游 Harness 每次拉取的目录状态绝对干净一致。

---

### Q6：“如果要从 1 本书扩展到 100 本书（十万级题目），这套架构哪里是瓶颈、怎么演进？”

- **核心答法（架构演进视野）**：
  1. **状态与锁**：从单机 `wave_state.json` 原子文件演进为分布式任务队列 + 关系型状态库（按分片粒度做分布式租约锁）。
  2. **审查吞吐**：把单账号串行 `review_concurrency=1` 演进为多配额池 / 多后端 Router 调度，并结合 `symbol_audit` 风险评分做分层抽检与静态特征路由。
  3. **跨书去重与词表动态演化**：利用当前沉淀的 `extra_tags` 词频（`>=15`）聚合晋升机制，配合题目结构/语义向量去重，形成跨教材的动态词表演化闭环。

---

## 四、 临门一脚自查清单

1. **核对并替换 3 个 `[X]` 占位符**：打开《明心数学》工作区中的 `reports/victory_audit_report.md` 与 `tests/regression/`，填入真实 `auto_fixed` 题数、`flagged` 题数与 `repro_*.py` 回归脚本数量。
2. **准备 2 个口述微案例**：熟记第 3 章（修循环小数上标漏点等 OCR 自动修复）与第 28 章 `ch28_068`（RGB 像素采样推翻视觉幻觉误判），面试官追问细节时可立即给出确定性证据链。
3. **串联 `shuati harness` 简历段落**：若简历中同时展示 `shuati harness`，建议用同一套题库规模与防泄露指标将两段项目咬合，形成“高质量语料生产 → Harness 推理与评测”的完整闭环叙事。
