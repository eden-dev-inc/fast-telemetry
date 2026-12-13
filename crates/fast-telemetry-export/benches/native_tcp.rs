//! Format-only comparison. Each row uses the same immutable source group.
//! Body sizes exclude HTTP, UDP and TCP headers. ClickHouse stops at rows.
use std::{hint::black_box, io::Write, time::Instant};

use fast_telemetry::otlp::{
    build_export_request, build_resource, encode_native_trace_export_request,
};
use fast_telemetry::{
    ClickHouseMetricBatch, CompletedSpan, DynamicCounter, ExportMetrics, SpanAttribute, SpanId,
    SpanKind, SpanStatus, TraceId,
};
use fast_telemetry_export::native::Encoder;
use flate2::{Compression, write::GzEncoder};
use prost::Message;

#[derive(ExportMetrics)]
#[metric_prefix = "bench"]
#[otlp]
#[clickhouse]
struct Source {
    #[help = "Total requests"]
    requests: DynamicCounter,
}

fn gzip(buf: &[u8]) -> usize {
    let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
    gz.write_all(buf).unwrap();
    black_box(gz.finish().unwrap()).len()
}

fn measure(name: &str, n: usize, mut run: impl FnMut() -> usize) {
    let size = run();
    let mut times = [0.0; 7];
    for time in &mut times {
        let start = Instant::now();
        let mut runs = 0u64;
        loop {
            for _ in 0..8 {
                black_box(run());
            }
            runs += 8;
            if start.elapsed().as_millis() >= 20 {
                break;
            }
        }
        *time = start.elapsed().as_nanos() as f64 / (runs as f64 * n as f64);
    }
    times.sort_by(f64::total_cmp);
    let bytes = if name.ends_with("rows") {
        "n/a".to_string()
    } else {
        size.to_string()
    };
    println!(
        "{name},{n},{:.2},{:.2},{:.2},{bytes}",
        times[3], times[0], times[6]
    );
}

fn main() {
    const TS: u64 = 1_800_000_000_000_000_000;
    let resource = build_resource("demo", &[]);
    let mut enc = Encoder::new(512 * 1024).unwrap();
    println!("format,records,median_ns_per_record,min_ns,max_ns,batch_bytes");
    for n in [1, 64, 512] {
        let input = Source {
            requests: DynamicCounter::new(4),
        };
        let spans: Vec<_> = (0..n)
            .map(|i| {
                let route = format!("path-{i}");
                input.requests.add(&[("route", &route)], 1000);
                CompletedSpan {
                    name: "serve".into(),
                    trace_id: TraceId::random(),
                    span_id: SpanId::random(),
                    parent_span_id: SpanId::INVALID,
                    kind: SpanKind::Server,
                    start_time_ns: TS + i as u64,
                    end_time_ns: TS + 100_000 + i as u64,
                    status: SpanStatus::Ok,
                    attributes: vec![SpanAttribute::new("route", route)],
                    events: vec![],
                }
            })
            .collect();
        let metric_body = || {
            let mut output = Vec::new();
            input.export_otlp(&mut output, TS);
            build_export_request(&resource, "bench", output).encode_to_vec()
        };
        let trace_body = || encode_native_trace_export_request(&resource, "bench", &spans);
        let mut text = String::new();
        let frame = enc.metrics("demo", "bench", TS, &input).unwrap().as_bytes();
        assert_eq!(&frame[8..12], &(n as u32).to_le_bytes());
        measure("metrics/ftb1", n, || {
            black_box(enc.metrics("demo", "bench", TS, &input).unwrap().as_bytes()).len()
        });
        measure("metrics/otlp", n, || black_box(metric_body()).len());
        measure("metrics/otlp+gzip", n, || gzip(&metric_body()));
        measure("metrics/dogstatsd", n, || {
            text.clear();
            input.export_dogstatsd(&mut text, &[]);
            black_box(&text).len()
        });
        measure("metrics/clickhouse-rows", n, || {
            let mut batch = ClickHouseMetricBatch::new("demo");
            input.export_clickhouse(&mut batch, TS);
            black_box(batch).total_rows()
        });
        measure("spans/ftb1", n, || {
            black_box(enc.spans("demo", "bench", &spans).unwrap().as_bytes()).len()
        });
        measure("spans/otlp", n, || black_box(trace_body()).as_bytes().len());
        measure("spans/otlp+gzip", n, || gzip(trace_body().as_bytes()));
    }
}
