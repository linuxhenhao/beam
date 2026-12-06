use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_paths(label: &str) -> BeamPaths {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    BeamPaths::from_root(std::env::temp_dir().join(format!(
        "beam-cli-schedule-{label}-{nanos}-{}",
        std::process::id()
    )))
}

fn write_runtime(paths: &BeamPaths, addr: &str) {
    let runtime = serde_json::json!({
        "pid": 1,
        "api_addr": addr,
        "started_at": chrono::Utc::now(),
        "log_path": "test.log",
    });
    std::fs::create_dir_all(paths.runtime_state_json().parent().unwrap()).unwrap();
    std::fs::write(
        paths.runtime_state_json(),
        serde_json::to_vec(&runtime).unwrap(),
    )
    .unwrap();
}

fn spawn_mock(
    status: u16,
    body: &'static str,
) -> (String, Arc<Mutex<Vec<u8>>>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_for_thread = captured.clone();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut buffer = [0u8; 4096];
        loop {
            let read = stream.read(&mut buffer).unwrap_or(0);
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
            if let Some(split) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..split]).to_ascii_lowercase();
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("content-length:")
                            .map(|value| value.trim().parse::<usize>().unwrap_or(0))
                    })
                    .unwrap_or(0);
                if request.len() >= split + 4 + content_length {
                    break;
                }
            }
        }
        *captured_for_thread.lock().unwrap() = request;
        let response = format!(
            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
    });
    (addr, captured, handle)
}

#[tokio::test]
async fn run_posts_real_request_and_accepts_run_id() {
    let paths = temp_paths("run");
    let (addr, captured, handle) = spawn_mock(202, r#"{"ok":true,"runId":"run-1"}"#);
    write_runtime(&paths, &addr);
    cmd_schedule(vec!["run".to_string(), "sched-1".to_string()], &paths)
        .await
        .expect("run should be accepted");
    handle.join().unwrap();
    let request = String::from_utf8(captured.lock().unwrap().clone()).unwrap();
    assert!(
        request.starts_with("POST /api/schedules/sched-1/runs"),
        "{request}"
    );
    assert!(request.contains("\"requestId\""), "{request}");
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn add_errors_when_daemon_is_missing_and_never_writes_locally() {
    let paths = temp_paths("missing");
    let err = cmd_schedule(
        vec![
            "add".to_string(),
            "0 9 * * *".to_string(),
            "daily".to_string(),
        ],
        &paths,
    )
    .await
    .expect_err("missing daemon must fail");
    assert!(err.to_string().contains("daemon state not found"), "{err}");
    assert!(!paths.schedules_json().exists());
}

#[tokio::test]
async fn add_posts_canonical_fields_over_http() {
    let paths = temp_paths("add");
    let (addr, captured, handle) = spawn_mock(
        201,
        r#"{"id":"sched-1","name":"daily","enabled":true,"prompt":"daily","parsed":{"display":"0 9 * * *"}}"#,
    );
    write_runtime(&paths, &addr);
    cmd_schedule(
        vec![
            "add".to_string(),
            "--id".to_string(),
            "sched-1".to_string(),
            "0 9 * * *".to_string(),
            "daily".to_string(),
        ],
        &paths,
    )
    .await
    .expect("add via http");
    handle.join().unwrap();
    let request = String::from_utf8(captured.lock().unwrap().clone()).unwrap();
    assert!(request.contains("\"schedule\":\"0 9 * * *\""), "{request}");
    assert!(
        request.contains("\"display\":\"0 9 * * * (UTC)\""),
        "{request}"
    );
    assert!(request.contains("\"workingDir\""), "{request}");
    assert!(request.contains("\"chatId\":\"local\""), "{request}");
    assert!(!request.contains("\"content\""), "{request}");
    assert!(!paths.schedules_json().exists());
    let _ = std::fs::remove_dir_all(paths.root());
}
