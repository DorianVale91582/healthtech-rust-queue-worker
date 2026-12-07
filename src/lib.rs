use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppointmentJob {
    pub message_id: String,
    pub patient_ref: String,
    pub appointment_ref: String,
    pub event: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotificationDecision {
    Send { text: String },
    Skip { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerError {
    MissingField(&'static str),
    Api { code: String, message: String },
    Transport(String),
    InvalidResponse(String),
}

pub fn decide_notification(job: &AppointmentJob) -> NotificationDecision {
    match job.event.as_str() {
        "appointment_confirmed" => NotificationDecision::Send {
            text: format!("Appointment {} is confirmed.", job.appointment_ref),
        },
        "appointment_cancelled" => NotificationDecision::Send {
            text: format!("Appointment {} was cancelled. Contact your care team.", job.appointment_ref),
        },
        _ => NotificationDecision::Skip {
            reason: "event is not patient-facing".to_string(),
        },
    }
}

pub struct RateLimiter {
    interval: Duration,
    next_slot: Instant,
}

impl RateLimiter {
    pub fn per_second(messages: u32) -> Self {
        let interval = Duration::from_millis(1000 / u64::from(messages.max(1)));
        Self { interval, next_slot: Instant::now() }
    }

    pub fn wait(&mut self) {
        let now = Instant::now();
        if self.next_slot > now {
            std::thread::sleep(self.next_slot - now);
        }
        self.next_slot = Instant::now() + self.interval;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_known_patient_events_are_sent() {
        let confirmed = AppointmentJob {
            message_id: "m-1".into(), patient_ref: "p-1".into(),
            appointment_ref: "a-1".into(), event: "appointment_confirmed".into(),
        };
        assert_eq!(decide_notification(&confirmed), NotificationDecision::Send {
            text: "Appointment a-1 is confirmed.".into(),
        });

        let internal = AppointmentJob { event: "billing_reconciled".into(), ..confirmed };
        assert_eq!(decide_notification(&internal), NotificationDecision::Skip {
            reason: "event is not patient-facing".into(),
        });
    }
}
