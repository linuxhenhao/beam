# beam: Rust Core Backend Design

Chinese: [beam.md](beam.md)

- Date: 2026-06-02

## Product Frame

Beam is a local-first bridge from Feishu conversations to existing agent CLIs. It keeps the agent running in a real local terminal session and exposes that session through cards, daemon APIs, and web terminal links. Beam should not become a separate agent platform that hides or replaces the CLI.

The core idea is one conversation thread mapped to one local session. Users interact from Feishu, while the actual CLI keeps its normal terminal context, files, credentials, and working directory.

## Architecture Overview

Beam is a Rust workspace:

- `beam-core`: shared config, IPC, session models, workflow/event-log types, and API types.
- `beam-daemon`: long-running process for Feishu WS integration, HTTP APIs, terminal proxy, session persistence, worker supervision, and workflow orchestration.
- `beam-worker`: per-session process that owns the CLI adapter and terminal backend.
- `beam-cli`: command-line entrypoint for starting/stopping the daemon and sending commands.

The daemon and worker communicate through structured IPC messages. The worker never directly owns Feishu card state; it reports updates and the daemon renders/persists them.

## Session Model

A session binds:

- Beam session id.
- Feishu chat/thread/root message.
- Bot and CLI identity.
- Working directory.
- Terminal backend/session metadata.
- Current screen and screenshot image key.
- Display mode.
- Lifecycle status.
- Optional adopted-session metadata.

The daemon persists sessions so that cards and runtime state can be reconstructed after restart.

Only an explicit `/close` (or the session-card close button) marks a session `Closed` and destroys the terminal backend. Worker/daemon exit and worker-reported `CliExit` (CLI/pane looked gone) only detach: the session stays `Active`, and the next inbound message respawns the worker and reattaches. A single failed liveness probe must not close the conversation.

## Worker Runtime

For each active session, the daemon starts a worker. The worker:

1. Builds a CLI spawn spec through the selected adapter.
2. Starts or attaches to the terminal backend.
3. Sends `Ready` to the daemon.
4. Samples the terminal screen.
5. Applies display-mode rendering.
6. Sends `ScreenUpdate` and optional `ScreenshotUploaded` events.
7. Accepts input, special keys, refresh, close, restart, and display-mode commands.

Worker logic should stay CLI/backend focused. Daemon logic should own user-facing side effects.

## Terminal and Screenshot Model

Beam separates three viewports:

- Terminal viewport: the real web viewer's interactive size.
- Card viewport: the Feishu screenshot display size.
- Fallback viewport: the temporary size used when no real viewer has reported size.

Current defaults:

- `fallback_cols = 120`
- `fallback_rows = 36`
- `card_cols = 120`
- `card_rows = 36`

The web terminal may resize the real pane through zellij web. Card screenshots are cropped to the card viewport and should not force the real terminal size.

## Feishu Card Lifecycle

Feishu message events and card actions enter the daemon through the event stream. Beam does not expose HTTP callback routes such as `/lark/events/{app_id}` or `/lark/cards/{app_id}` for Feishu interaction. Generic workflow webhooks remain separate connector entrypoints.

Streaming cards represent session state. The daemon should create and refresh terminal cards through the established card paths and must not mark the streaming card as the pending final-response target. Final assistant output should not patch over the terminal card.

Card actions include display toggle, screenshot refresh, read-only terminal open, write-link request, close/restart, export text, and workflow actions. Handlers must validate session identity and stale-card state.

For the full card inventory and the multi-language card contract, see [beam-cards.en.md](beam-cards.en.md).

## CLI Passthrough

Daemon slash-command classification should only intercept Beam daemon commands. Unknown slash commands are forwarded to the CLI through `raw_input`, preserving the user's ability to use CLI-native commands.

## Workflow Runtime

Workflows add an event-log-driven DAG layer on top of sessions. Activities can call agents, wait for humans, or run side effects. The event log is the recovery source of truth. Wait resolution, cancellation, worker crash, and side-effect completion must all materialize durable events.

## Scheduling

`schedules.json` is a projection of the canonical task map keyed by task id. Authoritative control records live in `state/schedule-controls/<task>.json` (incarnation, monotonic revision, full effective config, pause/delete tombstone, active run and settled run ids), and run history lives in `state/schedule-runs/<run>.json`. The daemon scans control records every 30 seconds; it does not add a high-resolution scheduler.

An automatic run identity is task + task incarnation + due UTC occurrence; a manual run identity is task + incarnation + a stable request ID. Under the shared schedule write lock the daemon persists the run as `Prepared`, then the control active-run reference, then the canonical-map projection. Only after the control references the run may it spawn, so an orphan `Prepared` run never executes. A run freezes the task revision, bot backend/CLI/model/args, working directory, prompt, route and delivery mode; session and turn IDs are preallocated and the normal session creation path is reused.

Completion waits on the exact turn's durable execution state and publication status, never on "the latest final". Execution (output ready/failed/cancelled/timeout/unknown) and delivery (not required/local saved/pending/delivered/partial/failed/unknown) are separate. Settlement releases ownership when the incarnation, active run and claim revision match; repeat/next-run projection additionally requires the claimed task revision to be unchanged. Unknown delivery retains ownership for review and never triggers a fresh model run. Local output is stored at `state/schedule-runs/<run>.output.md` with a digest. Cron keeps the existing five-field expression (`minute hour day-of-month month day-of-week`, no seconds) and UTC semantics: creation computes the first `next_run_at`, and success or failure settlement advances to the first UTC occurrence strictly after the terminal timestamp without disabling the task. After a restart, missed occurrences skip forward rather than replaying history. Once still disables after one run, Interval remains completion time plus minutes, and pause/delete overrides advancement so a paused or deleted task never advances or re-enables itself. CLI/dashboard Cron text names UTC explicitly.

The CLI performs schedule CRUD through the daemon HTTP API and never writes a second local schema; an unreachable daemon is an error. `beam schedule run` calls `POST /api/schedules/{id}/runs` and returns the run ID; `GET /api/schedules/{id}/runs/{run_id}` exposes the run record. A legacy array is reported as `migrationRequired` with an import inventory and is never converted automatically. Explicit import requires the caller to supply schedule, prompt, working directory, and route fields, archives the original array byte-for-byte to `schedules.legacy.json`, and imports the task disabled.

## Recovery Rules

After restart, Beam should:

- Reload config, bots, sessions, and workflow state.
- Restart or reattach workers where appropriate.
- Recover zellij web/proxy dependencies.
- Re-render cards from persisted state.
- Avoid duplicate final-output or side-effect delivery.

## Design Principles

- Keep behavior anchored in real Rust code, not stale docs.
- Preserve local terminal ownership and CLI semantics.
- Keep read-only and writable terminal access separate.
- Use structured IPC/events instead of parsing UI text when possible.
- Make generic external callbacks idempotent.
- Keep Chinese and English system design docs in sync.
