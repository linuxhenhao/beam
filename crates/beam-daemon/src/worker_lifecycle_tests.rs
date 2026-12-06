use super::*;
use crate::tests::test_helpers::{make_session, make_state, maybe_remove_dir, temp_paths};
use beam_core::SessionStatus;

#[test]
fn reported_cli_exit_keeps_session_active() {
    let mut session = make_session("s1");
    session.status = SessionStatus::Active;
    session.closed_at = None;
    session.worker_pid = Some(42);
    apply_reported_cli_exit(&mut session);
    assert_eq!(session.status, SessionStatus::Active);
    assert!(session.closed_at.is_none());
    assert!(session.worker_pid.is_none());
}

#[test]
fn build_init_preserves_strict_turn_attribution() {
    let paths = temp_paths("strict-attribution-init");
    let state = make_state(paths.clone(), HashMap::new());
    let mut session = make_session("s-strict");
    session.strict_turn_attribution = true;

    let init =
        build_init_from_session(&session, &state.config, &state.bots).expect("build init config");
    assert!(init.strict_turn_attribution);

    session.strict_turn_attribution = false;
    let init =
        build_init_from_session(&session, &state.config, &state.bots).expect("build init config");
    assert!(!init.strict_turn_attribution);
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn worker_event_admission_requires_the_current_generation() {
    let paths = temp_paths("worker-generation-admission");
    let state = make_state(paths.clone(), HashMap::new());
    let mut child = tokio::process::Command::new("/bin/true")
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn placeholder worker");
    let stdin = child.stdin.take().expect("stdin");
    state.workers.lock().await.insert(
        "s-generation".to_string(),
        WorkerHandle {
            child,
            stdin: Arc::new(Mutex::new(stdin)),
            generation: 2,
        },
    );

    assert!(
        !worker_event_is_current(&state, "s-generation", 1, 1).await,
        "an event from generation 1 must not reach the generation 2 handle"
    );
    assert!(
        !worker_event_is_current(&state, "s-generation", 2, 1).await,
        "the envelope generation must match the handle"
    );
    assert!(worker_event_is_current(&state, "s-generation", 2, 2).await);
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn reserve_worker_generation_persists_before_spawn() {
    let paths = temp_paths("worker-generation-reserve");
    let state = make_state(paths.clone(), HashMap::new());
    state
        .sessions
        .lock()
        .await
        .insert("s-reserve".to_string(), make_session("s-reserve"));

    let generation = reserve_worker_generation(&state, "s-reserve")
        .await
        .expect("reserve generation");
    assert_eq!(generation, 1);

    let loaded = load_sessions(&paths).await.expect("load sessions");
    assert_eq!(
        loaded["s-reserve"].worker_generation, 1,
        "generation must be durable before the worker is spawned"
    );
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn stale_eof_does_not_remove_replacement_handle_or_clear_pid() {
    let paths = temp_paths("worker-stale-eof");
    let state = make_state(paths.clone(), HashMap::new());
    let mut replacement = tokio::process::Command::new("/bin/sleep")
        .arg("1")
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn replacement");
    let replacement_pid = replacement.id();
    let stdin = replacement.stdin.take().expect("stdin");
    state.workers.lock().await.insert(
        "s-eof".to_string(),
        WorkerHandle {
            child: replacement,
            stdin: Arc::new(Mutex::new(stdin)),
            generation: 2,
        },
    );
    {
        let mut sessions = state.sessions.lock().await;
        let mut session = make_session("s-eof");
        session.status = SessionStatus::Active;
        session.closed_at = None;
        session.worker_pid = replacement_pid;
        session.worker_generation = 2;
        sessions.insert("s-eof".to_string(), session);
    }

    handle_worker_eof(&state, "s-eof", Some(u32::MAX), 1).await;

    assert!(
        state.workers.lock().await.contains_key("s-eof"),
        "old EOF must not remove the replacement handle"
    );
    let session = state
        .sessions
        .lock()
        .await
        .get("s-eof")
        .cloned()
        .expect("session remains");
    assert_eq!(session.worker_pid, replacement_pid);
    assert_eq!(session.worker_generation, 2);

    // A matching EOF still cleans up normally.
    handle_worker_eof(&state, "s-eof", replacement_pid, 2).await;
    assert!(!state.workers.lock().await.contains_key("s-eof"));
    let session = state
        .sessions
        .lock()
        .await
        .get("s-eof")
        .cloned()
        .expect("session remains");
    assert!(session.worker_pid.is_none());
    maybe_remove_dir(&paths.root().to_path_buf());
}
