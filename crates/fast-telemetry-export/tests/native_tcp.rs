#![cfg(feature = "native-tcp")]
use fast_telemetry::{
    CompletedSpan, Distribution, ExportMetrics, Histogram, MetricKind, MetricLabel, MetricLabels,
    MetricMeta, MetricVisitor, SpanAttribute, SpanEvent, SpanId, SpanKind, SpanStatus, TraceId,
};
use fast_telemetry_export::native::{Encoder, MAX_FRAME, Sender};
use std::{
    io::Write,
    process::{Command, Stdio},
    time::Duration,
};
use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};

struct Metrics;
impl ExportMetrics for Metrics {
    fn visit_metrics<V: MetricVisitor + ?Sized>(&self, v: &mut V) {
        let meta = |kind| MetricMeta {
            name: "requests",
            kind,
            help: "",
            unit: Some("ns"),
        };
        let labels = MetricLabels::one(MetricLabel {
            name: "route",
            value: "/λ",
        });
        v.counter(meta(MetricKind::Counter), labels, i64::MAX);
        v.gauge_i64(meta(MetricKind::Gauge), labels, -42);
        v.gauge_f64(meta(MetricKind::Gauge), labels, -0.25);
        let h = Histogram::new(&[4], 1);
        h.record(5);
        v.histogram(meta(MetricKind::Histogram), labels, &h);
        let d = Distribution::new(1);
        for sample in [0, 1, 2] {
            d.record(sample);
        }
        v.distribution(meta(MetricKind::Distribution), labels, &d);
        v.dynamic_overflow(meta(MetricKind::Counter), 3);
    }
}

fn span() -> CompletedSpan {
    CompletedSpan {
        trace_id: TraceId::from_hex("0123456789abcdef0123456789abcdef").unwrap(),
        span_id: SpanId::from_hex("0123456789abcdef").unwrap(),
        parent_span_id: SpanId::INVALID,
        name: "fetch".into(),
        kind: SpanKind::Server,
        start_time_ns: 20,
        end_time_ns: u64::MAX,
        status: SpanStatus::Error {
            message: "retry".into(),
        },
        attributes: vec![
            SpanAttribute::new("route", "/λ"),
            SpanAttribute::new("attempts", 2_i64),
            SpanAttribute::new("ratio", 0.25),
            SpanAttribute::new("cached", false),
        ],
        events: vec![SpanEvent {
            name: "sent".into(),
            time_ns: 25,
            attributes: vec![],
        }],
    }
}

#[test]
fn golden_empty_and_limits() {
    assert!(Encoder::new(MAX_FRAME + 1).is_err());
    assert!(Encoder::new(21).is_err());
    let mut enc = Encoder::new(22).unwrap();
    assert!(enc.metrics("", "", 0, &Metrics).is_err());
    assert!(enc.spans("", "", [&span()]).is_err());
    assert_eq!(
        enc.spans("", "", []).unwrap().as_bytes(),
        b"FTB1\x16\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0"
    );
}

#[test]
fn exact_capacity_and_dictionary_reset() {
    let mut e = Encoder::new(MAX_FRAME).unwrap();
    let first = e
        .metrics("demo", "test", 77, &Metrics)
        .unwrap()
        .as_bytes()
        .to_vec();
    let mut exact = Encoder::new(first.len()).unwrap();
    assert_eq!(
        exact
            .metrics("demo", "test", 77, &Metrics)
            .unwrap()
            .as_bytes(),
        first
    );
    assert!(
        Encoder::new(first.len() - 1)
            .unwrap()
            .metrics("demo", "test", 77, &Metrics)
            .is_err()
    );
    let mut s = span();
    s.name = "w".repeat(70000).into();
    assert!(e.spans("demo", "test", [&s]).is_ok());
    assert_eq!(
        e.metrics("demo", "test", 77, &Metrics).unwrap().as_bytes(),
        first
    );
}

#[tokio::test]
async fn one_connection_two_frames_with_fragmented_reads() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    assert!(Sender::new(addr, Duration::ZERO).is_err());
    let mut sender = Sender::new(addr, Duration::from_secs(2)).unwrap();
    let mut enc = Encoder::new(4096).unwrap();
    let mut expected = Vec::new();
    let first = enc.metrics("demo", "test", 77, &Metrics).unwrap();
    expected.extend_from_slice(first.as_bytes());
    sender.send(first).await.unwrap();
    let second = enc.spans("demo", "test", [&span(), &span()]).unwrap();
    expected.extend_from_slice(second.as_bytes());
    sender.send(second).await.unwrap();
    drop(sender);
    timeout(Duration::from_secs(3), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut actual = Vec::new();
        let mut part = [0; 3];
        loop {
            let n = socket.read(&mut part).await.unwrap();
            if n == 0 {
                break;
            }
            actual.extend_from_slice(&part[..n]);
        }
        assert_eq!(actual, expected);
    })
    .await
    .unwrap();
}

#[test]
#[ignore = "cross-language test requires python3"]
fn independent_receiver() {
    let mut child = Command::new("python3")
        .args(["tests/native_receiver.py", "--test"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut enc = Encoder::new(4096).unwrap();
    let mut pipe = child.stdin.take().unwrap();
    pipe.write_all(
        enc.metrics("demo", "test", 77, &Metrics)
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    pipe.write_all(
        enc.spans("demo", "test", [&span(), &span()])
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    // Identical length and endpoints force dictionary collisions. Also exercise
    // literal length boundaries, every span kind and absolute time escapes.
    let mut wide = Encoder::new(MAX_FRAME).unwrap();
    let mut cases = Vec::new();
    for (i, len) in [0, 1, 3, 4, 126, 127, 128, 65535, 65536]
        .into_iter()
        .enumerate()
    {
        let mut s = span();
        s.name = "x".repeat(len).into();
        s.parent_span_id = s.span_id;
        s.kind = [
            SpanKind::Internal,
            SpanKind::Server,
            SpanKind::Client,
            SpanKind::Producer,
            SpanKind::Consumer,
        ][i % 5];
        s.status = if i % 2 == 0 {
            SpanStatus::Ok
        } else {
            SpanStatus::Unset
        };
        s.end_time_ns = [19, 20, 20 + u32::MAX as u64 - 1, 20 + u32::MAX as u64][i % 4];
        s.attributes = vec![
            SpanAttribute::new("aaaa", i64::MIN),
            SpanAttribute::new("abba", true),
            SpanAttribute::new("abba", -0.0),
            SpanAttribute::new("aaaa", "λ".repeat(len)),
            SpanAttribute::new(
                "uuid",
                fast_telemetry::SpanValue::Uuid(
                    "218a3426-04fe-4518-b214-b28b746dc68c".parse().unwrap(),
                ),
            ),
        ];
        s.events[0].time_ns = 0;
        s.events[0].attributes = vec![SpanAttribute::new("inner", i as i64)];
        cases.push(s);
    }
    pipe.write_all(wide.spans("", "", &cases).unwrap().as_bytes())
        .unwrap();
    drop(pipe);
    assert!(child.wait().unwrap().success());
}

#[test]
fn debug_only_reports_size() {
    let mut encoder = Encoder::new(4096).unwrap();
    let frame = encoder.spans("example", "worker", [&span()]).unwrap();
    assert_eq!(
        format!("{frame:?}"),
        format!("Frame {{ bytes: {} }}", frame.as_bytes().len())
    );
}

#[cfg(target_os = "linux")]
async fn recover_stalled_stream(cancel: bool) {
    use tokio::net::TcpSocket;
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(4).unwrap();
    let short = Duration::from_millis(250);
    let long = Duration::from_secs(5);
    let mut sender = Sender::new(
        listener.local_addr().unwrap(),
        if cancel { long } else { short },
    )
    .unwrap();
    let mut enc = Encoder::new(MAX_FRAME).unwrap();
    let small = enc.spans("", "", []).unwrap();
    sender.send(small).await.unwrap();
    let (stalled, _) = listener.accept().await.unwrap();

    // Leave the peer open without reading. Allow for different TCP buffer sizes.
    let mut large = span();
    large.name = "x".repeat(MAX_FRAME / 2).into();
    let frame = enc.spans("", "", [&large]).unwrap();
    let mut interrupted = false;
    for _ in 0..32 {
        match timeout(if cancel { short } else { long }, sender.send(frame)).await {
            Ok(Ok(())) => continue,
            Err(_) if cancel => {}
            Ok(Err(e)) if !cancel && e.kind() == std::io::ErrorKind::TimedOut => {}
            other => panic!("unexpected send outcome {other:?}"),
        }
        interrupted = true;
        break;
    }
    assert!(interrupted, "reader did not exert backpressure");

    // The next send must reconnect, even if the old peer has not closed.
    let clean = enc.metrics("fresh", "test", 77, &Metrics).unwrap();
    timeout(long, async {
        sender.send(clean).await.unwrap();
        drop(sender);
        let (mut fresh, _) = listener.accept().await.unwrap();
        let mut received = Vec::new();
        fresh.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, clean.as_bytes());
    })
    .await
    .unwrap();
    drop(stalled);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn reconnect_after_write_timeout() {
    recover_stalled_stream(false).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn reconnect_after_cancelled_write() {
    recover_stalled_stream(true).await;
}

#[test]
fn oversized_batch_exposes_no_prefix_and_reuses_encoder() {
    let s = span();
    let single = Encoder::new(4096)
        .unwrap()
        .spans("demo", "test", [&s])
        .unwrap()
        .as_bytes()
        .to_vec();
    let mut enc = Encoder::new(single.len() + 12).unwrap();
    assert!(enc.spans("demo", "test", [&s, &s]).is_err());
    assert_eq!(enc.spans("demo", "test", [&s]).unwrap().as_bytes(), single);
    let mut many = span();
    many.attributes = (0..=u16::MAX)
        .map(|_| SpanAttribute::new("k", true))
        .collect();
    let mut large = Encoder::new(MAX_FRAME).unwrap();
    assert!(large.spans("demo", "test", [&many]).is_err());
    many.attributes.pop();
    assert!(large.spans("demo", "test", [&many]).is_ok());
}
