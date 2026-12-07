use healthtech_queue_worker::{decide_notification, AppointmentJob, NotificationDecision, RateLimiter, WorkerError};
use std::{env, process::Command, thread, time::Duration};

const BASE_URL: &str = "https://api.infrai.cc";
const QUEUE: &str = "appointment-events";

fn json_value(body: &str, key: &str) -> Option<String> {
    let marker = format!("\"{}\":\"", key);
    let start = body.find(&marker)? + marker.len();
    let rest = &body[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

fn call(method: &str, path: &str, payload: Option<&str>) -> Result<String, WorkerError> {
    let key = env::var("INFRAI_API_KEY").map_err(|_| WorkerError::Transport("INFRAI_API_KEY is required".into()))?;
    let mut attempt = 0;
    loop {
        let mut command = Command::new("curl");
        command.args(["-sS", "-X", method, "-w", "\n%{http_code}", &format!("{}{}", BASE_URL, path), "-H", &format!("Authorization: Bearer {}", key), "-H", "Content-Type: application/json"]);
        if let Some(body) = payload { command.args(["--data", body]); }
        let output = command.output().map_err(|e| WorkerError::Transport(e.to_string()))?;
        let raw = String::from_utf8_lossy(&output.stdout).to_string();
        let (body, status) = raw.rsplit_once('\n').ok_or_else(|| WorkerError::InvalidResponse(raw.clone()))?;
        let ok = body.contains("\"ok\":true") || body.contains("\"ok\": true");
        if !ok {
            let code = json_value(body, "code").unwrap_or_else(|| "API_ERROR".into());
            let message = json_value(body, "message").unwrap_or_else(|| "request rejected".into());
            if status == "429" && attempt < 4 {
                thread::sleep(Duration::from_millis(200 * 2u64.pow(attempt)));
                attempt += 1;
                continue;
            }
            return Err(WorkerError::Api { code, message });
        }
        return Ok(body.to_string());
    }
}

fn main() -> Result<(), WorkerError> {
    let queue = env::var("INFRAI_QUEUE").unwrap_or_else(|_| QUEUE.into());
    let mut limiter = RateLimiter::per_second(4);
    // POST /v1/queue/consume: take one appointment event for this worker.
    let envelope = call("POST", "/v1/queue/consume", Some(&format!("{{\"queue\":\"{}\",\"max_messages\":1,\"visibility_timeout\":30}}", queue)))?;
    let data = envelope
        .split_once("\"data\":")
        .map(|(_, value)| value)
        .ok_or(WorkerError::MissingField("data"))?;
    let payload = json_value(data, "payload").ok_or(WorkerError::MissingField("payload"))?;
    let job = AppointmentJob {
        message_id: json_value(data, "message_id").ok_or(WorkerError::MissingField("message_id"))?,
        patient_ref: json_value(&payload, "patient_ref").ok_or(WorkerError::MissingField("patient_ref"))?,
        appointment_ref: json_value(&payload, "appointment_ref").ok_or(WorkerError::MissingField("appointment_ref"))?,
        event: json_value(&payload, "event").ok_or(WorkerError::MissingField("event"))?,
    };
    limiter.wait();
    match decide_notification(&job) {
        NotificationDecision::Send { text } => println!("patient-safe notification: {}", text),
        NotificationDecision::Skip { reason } => println!("skipped: {}", reason),
    }
    let ack = format!("{{\"queue\":\"{}\",\"message_id\":\"{}\"}}", queue, job.message_id);
    call("POST", "/v1/queue/ack", Some(&ack))?;
    Ok(())
}
