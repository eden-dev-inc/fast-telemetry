# Experimental native TCP export

FTB1 lets an application send Fast Telemetry data directly to a controlled
receiver. The sender needs neither a database nor an OTLP collector. It is an
opt-in draft. Keep the existing exporters for interoperability.

Enable `native-tcp` on `fast-telemetry-export`. Disabling default features
avoids the OTLP and DogStatsD adapters. Run this on the export worker inside
Tokio with its time and network drivers enabled.

```rust
use fast_telemetry::{CompletedSpan, ExportMetrics};
use fast_telemetry_export::native::{Encoder, Sender};
use std::{io, net::SocketAddr, time::Duration};

async fn publish(endpoint: SocketAddr, now_ns: u64, metrics: &impl ExportMetrics,
                 completed: &[CompletedSpan]) -> io::Result<()> {
    // In a periodic worker, keep both objects outside the loop.
    let mut sender = Sender::new(endpoint, Duration::from_secs(2))?;
    let mut buf = Encoder::new(256 * 1024)?;
    sender.send(buf.metrics("orders", "api", now_ns, metrics)?).await?;
    sender.send(buf.spans("orders", "api", completed)?).await
}
```

A metric visit borrows names, labels and buckets. Span encoding also accepts
`SpanBatch::iter()` directly. Both write into the preallocated frame. No network
operation occurs inside a visitor. Avoid large synchronous visits on serving
threads. A failing encode exposes no prefix. Keep the input until the batch
decision, split oversized groups at the source or count rejection. Limit the
number of visited series and queued batches separately from the byte budget.

## Transport and failure contract

One connection carries consecutive independent frames. The sender serializes one
write at a time and has no internal queue. The deadline covers connect plus the
whole write. Cancellation, timeout or write failure drops the socket. The next
call opens a new connection. A successful return means local TCP acceptance.
Delivery can be uncertain after a failure. There is no automatic replay, remote
acknowledgement, deduplication, compression or transport authentication. Use
loopback or an authenticated encrypted tunnel for sensitive data. Do not expose
a plaintext collector publicly. Enforce producer identity independently of the
service name supplied in a frame.

An embedding worker must bound admission, retry delay and shutdown and count
rejected, written, uncertain and abandoned records separately. A durable adapter
needs its own acknowledgement and idempotency semantics. A future ShardTelemetry
receiver can decode this stream into native points or spans after validating
tenant, schema and resource limits. This is a proposed adapter. Existing
ShardTelemetry and ClickHouse listeners do not accept these bytes.

## FTB1 wire contract

Integers and IEEE 754 doubles are little-endian. IDs and UUIDs are raw bytes in
source order. There is no struct padding. Read exactly 20 bytes first.

| Offset | Type | Meaning |
| --- | --- | --- |
| 0 | 4 bytes | ASCII `FTB1`, includes version |
| 4 | u32 | Total bytes including header, 22 through 4,194,304 |
| 8 | u32 | Record count |
| 12 | u64 | Metric snapshot Unix nanoseconds, zero on span batches |

Next come service and scope strings, then exactly the stated number of records.
A tag byte selects each record. Senders generate homogeneous batches. A zero
count is valid. Reject bad magic, unknown tags, invalid UTF-8, impossible
lengths, invalid references, truncation and trailing bytes. Close the stream
after malformed data. Validate length before allocating. Cap decoded work and
memory as well as wire bytes. Repeated references can expand significantly.

Strings begin with one byte. Values 0–126 are literal byte lengths. 127
introduces a u32 length. Values 128–191 define slot (tag − 128) using a u16
length and those bytes. Values 192–255 read slot (tag − 192), consuming no
further bytes. Reset all 64 slots before each frame. Definitions may overwrite
a slot, and references use the most recent definition. Encoder placement is
private. It compares the full bytes before reuse. Lists start with a u16 item
count. Options use 0 for absent or 1 followed by the value.

### Metric records

After tag 1–6, read one kind byte (counter 0, gauge 1, histogram 2,
distribution 3, sampled timer 4), name, help, optional unit, then a list of
label name/value string pairs. The payload follows. Keep metadata kind
independent of encoding, including overflow and sampled timers.

| Tag | Payload |
| --- | --- |
| 1 | Signed i64 cumulative counter |
| 2 | Signed i64 gauge |
| 3 | f64 gauge |
| 4 | u64 count, u64 sum, list of (u64 upper bound, u64 cumulative count) |
| 5 | u64 count, sum and zero count, optional u64 min and max bounds, list of (i32 scale-zero index, u64 count) |
| 6 | u64 dynamic series overflow count |

Distribution index −1 is valid. Preserve bucket bounds as bounds. Never
substitute them for observed extrema. Readings retain the consistency semantics
of the source visitor.

### Span record

After tag 7, read trace ID (16), span ID (8), parent ID (8), name, kind
(internal 0, server 1, client 2, producer 3, consumer 4), u64 start nanoseconds,
end time, status (unset 0, OK 1, error 2 followed by a message string),
attributes and a list of events. Each event contains a name, time and
attributes. End and event times are u32 nanoseconds after start. The sentinel
0xffffffff introduces an absolute u64 timestamp, including for earlier events.
Reject addition overflow. Attributes are a list of string key plus one tagged
value. Tags are 0 string, 1 i64, 2 f64, 3 false, 4 true and 5 UUID (16 bytes).

## Run the checks

```sh
cargo test -p fast-telemetry-export --no-default-features --features native-tcp --test native_tcp -- --include-ignored
cargo bench -p fast-telemetry-export --features native-tcp,clickhouse --bench native_tcp
```

The first command runs the loopback and bounds tests plus a Python 3
[reference reader](../crates/fast-telemetry-export/tests/native_receiver.py)
with golden and malformed cases. The reader accepts a blocking buffered stream
such as a socket's binary file object. It materializes records for test use.

The [benchmark](../crates/fast-telemetry-export/benches/native_tcp.rs) reports
median and range across seven timed windows for 1, 64 and 512 observations.
It measures elapsed encoding time and payload bytes. It excludes transport,
receipt and storage. The same dynamic counters feed each metric path. Text
omits metadata and delivery guarantees, and ClickHouse stops at row construction.
The span baseline uses the optimized direct OTLP encoder. Gzip is forced at
the fast setting to expose the tradeoff. Real exporters can skip small bodies.

For release qualification compare matched deliveries on identical hardware,
rotate order and retain repetitions. Measure sender and receiver CPU per
accepted record, allocations, peak resident memory, actual network bytes,
p50/p99 delivery delay and loss. Include cold starts, high label churn, long
strings, congested readers, interruption mid-frame and reconnection. Report
where compression or a simpler format wins. Keep any durable or authenticated
profile separate from a best-effort socket write.
