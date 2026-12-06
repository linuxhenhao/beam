use super::*;

/// Process-wide worker generation, captured at startup from `InitConfig`.
/// Each worker process serves exactly one session, so a global is sufficient
/// and every emitted event is automatically tagged without touching the many
/// call sites that build `WorkerToDaemon` values.
static WORKER_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(serde::Serialize)]
struct WorkerEventEnvelopeRef<'a> {
    generation: u64,
    payload: &'a WorkerToDaemon,
}

pub(crate) fn set_worker_generation(generation: u64) {
    WORKER_GENERATION.store(generation, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) async fn send_message(
    stdout: &Arc<Mutex<tokio::io::Stdout>>,
    msg: &WorkerToDaemon,
) -> Result<()> {
    let envelope = WorkerEventEnvelopeRef {
        generation: WORKER_GENERATION.load(std::sync::atomic::Ordering::Relaxed),
        payload: msg,
    };
    let mut out = stdout.lock().await;
    out.write_all(serde_json::to_string(&envelope)?.as_bytes())
        .await?;
    out.write_all(b"\n").await?;
    out.flush().await?;
    Ok(())
}
