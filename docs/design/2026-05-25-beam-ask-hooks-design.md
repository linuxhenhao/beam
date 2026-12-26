# beam askUserQuestion：从 skill 触发改为 hook 触发

English: [2026-05-25-beam-ask-hooks-design.en.md](2026-05-25-beam-ask-hooks-design.en.md)

- 日期：2026-05-25
- 分支：`feat/beam-ask-hooks`（基于 `feat/beam-ask`）
- 状态：已落地到 Rust 实现；本文保留原始设计背景，并在实现说明中记录当前代码路径。

## 1. 背景与目标

`feat/beam-ask` 分支已实现一套"向飞书用户发起阻塞式选择题"的能力，但**触发方式是 skill 驱动**：

- `src/skills/definitions.ts` 里的 `ASK_SKILL`（名为 `beam-ask` 的 SKILL.md）教 agent："要让用户选就 shell 调 `beam ask buttons --options ...`"。
- `beam ask` 子命令 → `fetch http://127.0.0.1:<ipcPort>/api/asks` → daemon `ask-broker` → `ask-card` 发飞书互动卡片 → 用户点按钮 → broker settle → 答案沿长轮询回 CLI stdout。

**skill 触发的根本问题**：依赖 agent 肯读 skill、且肯放弃自己**原生的 AskUserQuestion 工具**改调 `beam ask`。这不可靠——多数 agent 默认用自带的提问工具，skill 抢不过，于是问题根本到不了飞书。

**目标**：把"触发/进料"从 skill 改为 **hook 拦截 agent 原生 askUserQuestion**，做到无需提示词配合、透明自动地把问题送到飞书并把答案送回 CLI。**进料/回传两端新增，daemon 中段尽量复用**：审批人链、daemon route 骨架、env 注入零改动；broker / card / types 因要完整支持多选 + 多问而做向后兼容的扩展（见 §7），而非另起炉灶。

### 非目标（本期不做）

- 终端原生 CLI（Kimi / Gemini / Coco / Aiden 等）的答案回传。这些 CLI 的 hook 只能"给出问题"、不能程序化回填，答案必须靠 PTY 键盘注入，可靠性是另一个等级（见 §8）。**本期只做 directive 回填三家，dogfood 通过后再做剩下的。**

### 本期明确包含

- **多选（multiSelect）与多问题（questions[] 长度 > 1）的完整保真。** 不降级。这要求把 ask 的问答模型从"单问单选、点按钮即答"升级为"N 个问题、每问单选或多选、一次提交"——会扩展 broker / card / types 三个模块（见 §7），但保持对现有 `beam ask buttons` 单选子命令的向后兼容。

## 2. 设计原则

1. **融会贯通，不盲抄。** 桌面端 x-desktop-app 有成熟实现，但它深度耦合 Electron / IPC / SessionState，与 beam 的 daemon-worker + localhost HTTP + 飞书卡片骨架完全不同。我们**只借鉴其领域结论**（各 CLI 的事件名映射、payload 形状、directive 形状），代码按 beam 风格原生重写。
2. **最大化复用现有 ask 基础设施。** `ask-broker` / `ask-card` / `ask-api`（审批人链）/ `card-handler` / daemon `/api/asks` route 一律不动，hook 客户端打同一个 `/api/asks`。
3. **hook 失败必须优雅降级**，绝不能让 agent 永久卡死等一个永不返回的答案（见 §9）。

## 3. 要从桌面端"吃透"的领域知识（认知，非代码）

| 知识点 | 内容 |
| --- | --- |
| askUserQuestion 入口事件 | Claude=`PermissionRequest`(tool=AskUserQuestion)；Codex=`PermissionRequest`(permission_request)；OpenCode=`QuestionAsked` / `permission.asked` |
| payload 字段形状 | `tool_input.questions[]`，每项含 `question`、`options[]`、`multiSelect`；各家异名/嵌套差异 |
| 阻塞式回填协议 | Claude hook 通过 stdout directive 回填；OpenCode question 通过插件回调给 `beam hook opencode`，permission 通过注入的 OpenCode v1 client 直接 reply |
| hook 安装格式 | Claude=`~/.claude/settings.json` hooks；Codex 不安装结构化 ask hook；OpenCode=JS 插件，安装到 `~/.config/opencode/plugins/beam-ask.js` |
| directive / reply 形状 | Claude=`hookSpecificOutput.decision.updatedInput.answers`；OpenCode question=`{type:'answer', answers:string[][]}`；OpenCode permission=`postSessionIdPermissionsPermissionId({ path:{ id:sessionID, permissionID:requestID }, body:{ response } })` |

> 注：以上为设计输入，实现时需在 beam 内对各 CLI 当前版本逐一**实测核验**，不照抄桌面端的具体字段常量。

## 4. 架构与数据流（新）

```
agent 调用原生 AskUserQuestion
  → CLI 触发 hook（Claude=PermissionRequest / Codex=permission_request / OpenCode=QuestionAsked / permission.asked）
  → 执行 `beam hook <cliId>`（新子命令；hook 客户端）
      · 从 stdin 读 hook JSON
      · 按 cliId 用 adapter 解析出 { prompt, options[] }
      · 复用 §6 env（BEAM_SESSION_ID/CHAT_ID/LARK_APP_ID/ROOT_MESSAGE_ID）
      · POST http://127.0.0.1:<ipcPort>/api/asks（与 `beam ask` 完全同一路）
      · 长轮询挂起，等 AskResult
  → daemon: parseAskBody → resolveAskApprovers → registerAsk（broker，不变）
  → ask-card 发飞书互动卡片（不变）
  → 用户点按钮 → card-handler → tryResolveAsk → broker settle（不变）
  → AskResult 回到 `beam hook` 进程
      · adapter 把 selected(key) + 原始 payload → 该 CLI 的 directive
      · 写 directive 到 stdout
  → CLI 消费 directive，agent 拿到答案，继续执行
```

**与现状的差异仅在两端**：进料端（skill 子命令调用 → hook 客户端）和回传端（stdout 打印 key → stdout 打印 directive）。中间 daemon 全链路零改动。

## 5. 组件分解

### 5.1 hook 客户端：`beam hook <cliId>`（Rust：`crates/beam-cli/src/ask_hook.rs`）

- 职责：stdin→解析→POST `/api/asks`→等结果→stdout 输出 directive。
- 与 `cmdAsk` 共享 daemon 发现（`findDaemon`）、`/api/asks` POST、长轮询逻辑——抽出公共 `postAsk()` 复用，避免两份。
- 输入：`cliId`（claude-code / codex / opencode）作为参数；hook JSON 从 stdin。
- 输出：directive JSON 到 stdout（成功）或安全的"放行/无操作"directive（降级，见 §9）。

### 5.2 per-CLI adapter 归一层（Rust：`crates/beam-cli/src/ask_hook.rs`）

每个 CLI 一个纯模块，两个纯函数（已按多问 + 多选建模）：

```ts
// 内部统一问题结构
interface AskQuestion { prompt: string; options: AskOption[]; multiSelect: boolean }

// 入：原始 hook payload → 出：问题数组（或 null = 非 askUserQuestion，放行）
parseQuestions(payload: unknown): { questions: AskQuestion[]; raw: ParsedRaw } | null

// 入：每问选中的 key（单选 1 个、多选 ≥0 个）+ 原始 payload → 出：该 CLI 的 directive 字符串
// answersByQuestion[i] 对应 questions[i] 选中的 key 数组
formatAnswer(answersByQuestion: string[][], raw: ParsedRaw): string
```

- 当前 Rust 实现集中在 `crates/beam-cli/src/ask_hook.rs`，由 `beam hook <cliId>` 按 cliId 分发。
- 纯解析/格式化逻辑有单测覆盖（对照各 CLI 真实 payload 样本，含多问 / 多选样本）。

### 5.3 hook 安装：`install_hooks_at`（Rust：`crates/beam-cli/src/hook_setup.rs`）

- 幂等：内容不变不写（对齐 `ensureSkills` 行为）。
- Claude hook 写入 `~/.claude/settings.json`，命令指向 `beam hook claude-code`。
- OpenCode 插件模板独立存放在 `crates/beam-cli/assets/opencode/beam-ask.js`，由 `include_str!` 嵌入二进制，并安装到 `~/.config/opencode/plugins/beam-ask.js`。
- OpenCode 插件只给 OpenCode 使用，内部固定 `BEAM_CLI_ID = "opencode"`；不再通过模板占位符注入 cli id。

### 5.3.1 OpenCode permission 回填约束

- 保持异步 `permission.asked` event，不使用同步 `permission.ask` hook。
- 使用 OpenCode 注入到插件入参里的 v1 client：`client.postSessionIdPermissionsPermissionId(...)`。
- 不使用 `serverUrl` 重新构造 HTTP client；本机实际可能没有独立监听端口，插件内 server URL 也可能不可达。
- 不使用 v2 SDK，除非 OpenCode 插件运行时明确注入 v2 client。

### 5.4 复用与扩展

**零改动复用**：`ask-api.ts`（审批人链）、daemon `/api/asks` route 的鉴权/审批/广播骨架、worker `BEAM_*` env 注入（worker.ts:2663）。

**需向后兼容地扩展**（因多选 + 多问，见 §7）：
- `ask-types.ts`：问答模型从"单问 + 扁平 options + 单选"扩为"questions[]、每问 single/multi"；`AskResult.selected` 从 `string` 扩为按问题分组的 `string[][]`。保留旧单选形态的兼容映射，`beam ask buttons` 子命令与其现有测试不破。
- `ask-broker.ts`：`tryResolveAsk` 从"首次有效点击即 settle"改为"累积每问的勾选态、收到 Submit 才 settle"；单选问题仍可点击即记。
- `ask-card.ts`：从"按钮即答"升级为"每问渲染选项（单选=单选钮语义、多选=可勾选）+ 一个 Submit 按钮"，settle 时 PATCH 成终态。
- `card-handler.ts`：区分 toggle（记录勾选，不 settle）与 submit（收口 settle）两类动作。

### 5.5 退役 `ASK_SKILL`

- 从 `BUILTIN_SKILLS` 移除 `beam-ask`，加入 `RETIRED_SKILL_NAMES`，让 `ensureSkills` 自动清掉已装到各 CLI 的旧 SKILL.md。
- **保留 `beam ask` 子命令**：作为手动 / 脚本 / workflow 的显式入口仍有价值，只是不再靠 skill 推给 agent 自动用。

## 6. 复用的会话上下文（env）

hook 客户端运行在 CLI 子进程里，自动继承 worker 注入的 `BEAM_SESSION_ID` / `BEAM_CHAT_ID` / `BEAM_LARK_APP_ID` / `BEAM_ROOT_MESSAGE_ID`（worker.ts:2663 现已注入），与 `beam ask` 同源，无需新增注入。

## 7. 问答模型：完整支持多问 + 多选

原生 askUserQuestion 是 `questions[]`（可能多问）、每问 `options[]`、可能 `multiSelect: true`；而现有 `ask-broker` / `ask-card` 模型是**单问 + 扁平 options + 单选按钮**。本期**不降级**，把模型升级为原生匹配的通用形态：

**统一模型：N 个问题 × 每问单选或多选 × 一次提交。**

- 卡片渲染 `questions[]` 的每个问题为一个分区，分区内列出该问的选项：
  - 单选问题：选项互斥，点一个即记为该问的答案。
  - 多选问题：选项可勾选/取消，允许选多个（含 0 个，若该 CLI 语义允许）。
- 卡片底部一个 **Submit** 按钮；用户调好所有问题的勾选后点 Submit，broker 才 settle，一次性收集全部答案。
- 这一模型是 multiSelect 与多问的超集：单问单选是它的退化特例，因此**现有 `beam ask buttons` 单选语义作为特例继续工作**（向后兼容）。

**连带改动**（详见 §5.4）：`ask-types`（结果结构按问分组 `string[][]`）、`ask-broker`（累积勾选 + Submit 才 settle）、`ask-card`（勾选 + Submit 卡片）、`card-handler`（toggle / submit 两类动作）。`ask-api` 审批链、daemon route 骨架不变。

**向后兼容要求**：扩展 `AskResult` / broker 行为时，保留旧单选形态的映射，`beam ask` 子命令及其现有测试零回归。

## 8. 范围与分期

| 阶段 | 内容 | 出口 |
| --- | --- | --- |
| 本期 | directive 三家（Claude / Codex / OpenCode）端到端 hook 接管 + 退役 ASK_SKILL | dogfood 验证：三家原生提问能自动到飞书、点选后答案正确回填、CLI 继续 |
| 后续 | 终端原生那批：hook 取问题 + 复用现有 `tui_keys`/截屏链路回传 | 单独立项、单独验 |

## 9. 错误处理与降级（关键）

hook 客户端必须保证：**任何异常都不能让 agent 永久阻塞**。

- daemon 不可达 / 无 approver / 超时 / 解析失败 → hook 客户端输出对应 CLI 的"放行/无操作"或显式询问 directive，让 CLI 回退到它**原生的**提问交互（即用户在终端自己答），而不是挂死。对于 Antigravity `PreToolUse` 的 `run_command` 权限场景，默认缺省 decision 会放行，因此异常路径必须显式返回 `{"decision":"ask"}`，不能返回 `{}`。
- 这等价于"hook 接管失败时，优雅退回到没有 beam 接管的原状"。
- 各 CLI 的"无操作 directive"形状需实测确认（通常是不带 decision 的空 `hookSpecificOutput` 或允许放行）。

## 10. 与截屏路的关系（ScreenAnalyzer 已移除）

- 基于 LLM 的 ScreenAnalyzer 已于 2026-12 移除（不允许依赖 LLM）。终端原生提问只走确定性路径：CLI hook、grok plan approval 检测、herdr / herdr-core 后端的 `blocked` 状态 + `worker_runtime/blocked_prompts.rs` 屏幕解析。
- 因此不再存在 "hook 卡 + 截屏卡" 双重弹卡问题。

## 10.1 Antigravity（agy）插件

- 插件资源内嵌于 `crates/beam-cli/assets/antigravity/{plugin.json,hooks.json}`，安装到 `~/.gemini/config/plugins/beam-bridge/`。
- `PreToolUse` 匹配 `ask_question` 与 `run_command`（两个独立 matcher 组）。
- `ask_question`：飞书作答后以 `deny` + reason（携带答案）回给模型。
- `run_command`：仅当参数 `BypassSandbox: true`（agy 唯一会弹交互确认框的情形）时发飞书 Allow/Deny 卡片，映射为 `{"decision":"allow"}` / `{"decision":"deny"}`；沙箱内命令及其他工具一律 `{}` 放行，避免每条命令都要飞书确认。
- 降级：`run_command` 权限场景在 session 解析失败、daemon 不可达、ask 失败/超时时返回 `{"decision":"ask"}` 回退到终端原生确认（同时保留本地 Always Allow 缓存）；hook 超时配置为 3900s，大于 1h 的 ask 超时，避免 agy 先超时 fail-open。
- 安装时机：`beam setup`、`beam hook install`，以及每次 daemon 启动（`beam start` / `beam restart` / 自启）自动执行；写入幂等（`write_if_changed`），失败只记 warning、不阻塞启动。

## 11. 测试策略

- adapter 纯函数单测：对照三家真实 hook payload 样本，测 `parseQuestions`（含非 askUserQuestion 放行、单问单选、多选、多问多组）与 `formatAnswer`（含多选/多问的 directive 形状）。
- broker 扩展单测：累积勾选、单选即记、Submit 才 settle、多问全收集、超时/失效路径；并补 toggle/submit 的抢答与 nonce 用例。
- 向后兼容回归：现有 `ask-broker` / `ask-card` / `ask-api` 测试与 `beam ask buttons` 单选语义零回归。
- hook 客户端：mock daemon `/api/asks`，测正常回填、超时、daemon 不可达三条降级路径。
- dogfood：三家真实 CLI 各跑一次原生提问（含一个多选/多问场景），飞书点选 Submit，确认答案正确进 CLI。

## 12. 风险与未决

- 各 CLI hook 配置格式 / directive 形状会随上游版本变动——需实测当前版本，并考虑版本门控（对齐桌面端经验）。
- broker 从"点击即 settle"改为"Submit 才 settle"是行为变更：需确保 `beam ask` 子命令的旧单选语义与测试零回归（兼容映射）。
- 多选/多问卡片的飞书交互形态（勾选组 + Submit）需确认在飞书互动卡片能力内可实现且体验可接受。
- 去重策略（§10）的具体实现位置待落实现细节时确认。
