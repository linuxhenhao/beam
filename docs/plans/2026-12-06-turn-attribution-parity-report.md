# Turn 归因与提交确认对齐报告（2026-12-06）

## 背景

飞书 turn 与 CLI transcript 之间的输入/输出归属此前存在几类问题：

- CLI 已经接收输入，但 3.2 秒内没等到 `history.jsonl` 落盘，worker 误报
  `Codex did not accept the input`。
- 判失败后没有登记 pending input；Codex rollout 开头的
  `AGENTS.md` / `<environment_context>` user 消息被当成一轮真实输入，
  导致后续最终回复归不到 turn 而被丢弃。
- resume / daemon 重启后，worker 从 transcript 起点重放旧事件，旧输入和
  旧回复被再次归因。
- `history.jsonl` 是同一 `CODEX_HOME` 下所有 pane 共享的全局文件；并发
  pane 提交相同文本时可能拿到别的 pane 的 session id。
- Codex 新版可能不再给最终 assistant 消息写 `phase: "final_answer"`，
  只写每轮一次的 `event_msg.task_complete`。

本报告覆盖本地 `main` 领先 `origin/main` 的 turn 相关提交，以及本次
提交确认对齐。分支：`fix/codex-submit-confirmation`。

## 提交范围

核心 turn 归因/提交确认：

- `99950f5 fix(adapter): 输入到输出的来源归因`
- `b7b502c feat(adapter): 扩展全部 CLI 的 turn 归因`
- `222e123 fix(adapter): 恢复时跳过历史 transcript`
- `3ce96aa fix(worker): 对齐 Codex 提交确认与 turn 归因`

支撑 turn 生命周期/投递：

- `c59f3d0 feat(turn): 不可变 turn 上下文与恢复投影`
- `ed6396c fix(runtime): 有序持久化与 worker generation fencing`
- `18a81af feat(send): 显式 turn 与响应类型`
- `e1d19a0 fix(delivery): 每 turn 发布账本与检查点恢复`

同分支还包含与本主题无关的 schedule/compat 提交（`d69baf4`、`331c6c8`、
`587ad55`、`97ee3cc`、`34c9685`）。

## 设计

### 输入发生登记

`adapter/turn_input.rs` 定义 `PendingInputOccurrence`、`TurnBinding` 与
`OutputAttribution`：

- `PendingInputOccurrence` 在 adapter 真正输入 CLI 之前登记，保存
  `turn_id`、规范化文本和 transcript 字节边界。
- 每个 adapter 的 `poll` 把 `user` 事件与 pending occurrence 按文本和
  边界匹配，形成 FIFO 的 `Bound` / `Local` / `Unattributed` 绑定。
- 终态输出弹出最早的绑定：`Bound` 打上真实 turn id；adopt 模式的本地
  输入形成 `Local` turn；managed 模式无法归属的输出丢弃而不是错投。

### managed 与 adopt

- managed（非 adopt）会话只有 daemon 会写入输入，对不上 pending 的
  `user` 事件（初始 `AGENTS`/`environment_context`、resume 历史）直接
  忽略。
- adopt 会话允许用户在终端直接输入，不匹配 pending 的事件合成为
  “终端本地对话”。

### 恢复边界

`TranscriptCursor::start_boundary` 记录 worker 启动时的 transcript 字节
位置；resume/adopt 只处理边界之后的事件，避免重放上一轮 worker 的输入
和回复。新会话从 0 开始。

### 提交确认

`3ce96aa` 把 Codex 的提交确认改为：

1. 输入框里看见过粘贴的草稿，按 Enter 后草稿被清空/变占位符 → 视为
   已接收。`history.jsonl` 只负责补 session id。
2. 仍未确认时，20 秒后由 `Adapter::recheck_submit` 再查：
   - rollout 已写入本轮 user record → 已消费；
   - `history.jsonl` 迟到 → 已消费并补 session id；
   - 两者都没有 → 才发中性提示
     `submit was not confirmed (it may still be running)`。
3. `history` 文本比较兼容 Codex 的 trim 行为。

### 终态

有 `phase: "final_answer"` 的 assistant 消息时以它为准，并忽略
`task_complete`（同一答案的另一种表示）；没有该 phase 的 rollout 使用
`event_msg.task_complete.last_agent_message` 收尾。

### 共享 history 的 session 归属

`history.jsonl` 命中的 session id 只有属于当前 CLI pid 打开的 rollout
fd 集合时才绑定；空集合、无法枚举或外来 id 都不绑定，后续由 pid
探测补齐，避免并发 pane 串会话。

## 行为变化

- CLI 已接收但 history 迟到时不再出现假失败告警。
- managed 会话的首个回复不再被初始上下文绑定吞掉。
- resume 后不重放历史输入/回复。
- 新版 Codex 没有 `phase: final_answer` 时仍能拿到最终回复。
- 并发 pane 相同文本不再交叉绑定 session。

## 验证

- `scripts/check-all.sh` 全部通过。
- `cargo test -p beam-worker`：337 passed，5 ignored。
- Codex 专项 38 条，新增覆盖：
  - 提交被输入框/transcript/history 三种证据确认；
  - history 迟到时 20 秒复核压掉告警；
  - managed 会话忽略初始上下文 user 事件；
  - `task_complete` 回退与 `final_answer` 去重；
  - shared history 的 pid rollout ownership。
- `cargo clippy -p beam-worker --all-targets -- -D warnings`、`cargo fmt`
  与 Rust 单文件行数检查通过。

## 已知边界

- 活动证据目前使用 transcript user record 与 history，尚未接入
  pty 字节活动 / 发送回执账本。
- fd 枚举被沙箱拒绝时 ownership 按未证明处理，依赖 pid 探测补绑。
- 屏幕诊断分类（草稿停留、交互菜单、未登录、session 锁）尚未实现。
- 未匹配事件缓存重放未照搬 botmux：pending input 已改为提交前登记，
  原竞态不再存在。
