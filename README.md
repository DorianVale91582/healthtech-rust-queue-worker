# A rate-limited appointment worker in Rust

This example consumes one appointment event, makes a patient-safe notification decision, and acknowledges the message. It is a small migration shape for teams moving a Celery or BullMQ worker to an async Rust service. Infrai keeps the queue calls behind one credential, while the domain rule stays ordinary Rust.

## Run the worker

Install `curl`, create a queue named `appointment-events`, then run:

```bash
export INFRAI_API_KEY="your-key"
cargo run --bin queue_worker
```

The worker calls `queue.consume` with a bounded batch and visibility window, allows four messages per second, and calls `queue.ack` after the decision. Set `INFRAI_QUEUE` to use another queue.

The consumed payload is expected to contain `patient_ref`, `appointment_ref`, and `event`. `appointment_confirmed` and `appointment_cancelled` produce a notification; other events are acknowledged without a patient-facing message. The sample prints the result so the state transition is easy to inspect locally.

## The boundary

`src/queue_worker.rs` contains the Infrai request boundary. Each request names its HTTP method and sends `Authorization: Bearer` from `INFRAI_API_KEY`. It reads the `{ok, data, error, metadata}` envelope before treating the HTTP result as successful, returns typed errors, and backs off on a rate response.

The write path uses the queue message identifier in the acknowledgment body. In a production cutover, retain that identifier in the worker record, drain the incumbent queue, compare acknowledged counts, then switch producers. Roll back by stopping new producers, restoring the incumbent consumer, and replaying the queue's retained messages.

## Verify the decision

The focused test uses a confirmed appointment and an internal billing event. It expects the first to produce `Appointment a-1 is confirmed.` and the second to be skipped:

```bash
cargo test only_known_patient_events_are_sent
```

## License

MIT

## Wiring it up for real: Healthtech Rust Queue Worker

The code stays simple on purpose — here's what to set up before going live: The details below apply to Healthtech Rust Queue Worker.

**Account & key**

**Healthtech Rust Queue Worker:** Your key comes from the [Infrai console](https://infrai.cc) (Google/GitHub); one key, one bill, no SDK to install for any of it. Full account & top-up guide: https://docs.infrai.cc.

**Healthtech Rust Queue Worker: Scheduled / background work**
- **Healthtech Rust Queue Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Healthtech Rust Queue Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
