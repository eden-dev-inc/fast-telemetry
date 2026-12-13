//! Experimental Fast Telemetry binary export over a persistent TCP stream.
//!
//! Use one reusable [Encoder] and [Sender] per background export worker.
//! Encoding visits borrowed data synchronously. No socket is touched while a
//! metric group is being visited. Send only over a trusted or protected link.
//! See `docs/native-tcp.md` for the FTB1 wire contract and delivery semantics.

use std::{io, net::SocketAddr, time::Duration};

use fast_telemetry::{
    CompletedSpan, ExportMetrics, SpanAttribute, SpanKind, SpanStatus, SpanValue,
};
use tokio::{io::AsyncWriteExt, net::TcpStream, time::timeout};

mod metrics;

/// Maximum complete frame in bytes, including its header.
pub const MAX_FRAME: usize = 4 * 1024 * 1024;
const HEADER: usize = 20;
const SLOTS: usize = 64;

fn limit() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "FTB1 batch exceeds a wire or buffer limit",
    )
}

/// A complete, immutable batch. Borrows its encoder until the last use.
#[derive(Clone, Copy)]
pub struct Frame<'a>(&'a [u8]);

// Debugging a failed send must not log labels, span attributes or identifiers.
impl std::fmt::Debug for Frame<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Frame")
            .field("bytes", &self.0.len())
            .finish()
    }
}

impl<'a> Frame<'a> {
    /// All bytes ready to send, including length and version.
    pub fn as_bytes(self) -> &'a [u8] {
        self.0
    }
}

/// Reusable scratch space. Each frame is independently decodable.
pub struct Encoder {
    bytes: Vec<u8>,
    max: usize,
    // Offsets into this frame avoid copying or retaining borrowed strings.
    slots: [(usize, usize); SLOTS],
    count: u32,
}

impl Encoder {
    /// Allocate the complete byte budget once, outside recording and export loops.
    pub fn new(max: usize) -> io::Result<Self> {
        if !(HEADER + 2..=MAX_FRAME).contains(&max) {
            return Err(limit());
        }
        Ok(Self {
            bytes: Vec::with_capacity(max),
            max,
            slots: [(0, 0); SLOTS],
            count: 0,
        })
    }

    /// Visit one cumulative metric group. All observations use the supplied Unix nanoseconds.
    pub fn metrics(
        &mut self,
        service: &str,
        scope: &str,
        time_ns: u64,
        metrics: &(impl ExportMetrics + ?Sized),
    ) -> io::Result<Frame<'_>> {
        self.begin(service, scope, time_ns)?;
        self.visit(metrics)?;
        Ok(self.finish())
    }

    /// Encode borrowed spans, including a `SpanBatch::iter()`, in source order.
    /// The iterator is consumed. Keep the original batch until delivery is decided.
    pub fn spans<'s>(
        &mut self,
        service: &str,
        scope: &str,
        spans: impl IntoIterator<Item = &'s CompletedSpan>,
    ) -> io::Result<Frame<'_>> {
        self.begin(service, scope, 0)?;
        for span in spans {
            self.span(span)?;
            self.count += 1;
        }
        Ok(self.finish())
    }

    fn begin(&mut self, service: &str, scope: &str, ns: u64) -> io::Result<()> {
        self.bytes.clear();
        self.slots.fill((0, 0));
        self.count = 0;
        self.bytes.extend_from_slice(b"FTB1");
        self.bytes.extend_from_slice(&[0; 8]);
        self.bytes.extend_from_slice(&ns.to_le_bytes());
        self.literal(service)?;
        self.literal(scope)
    }

    fn finish(&mut self) -> Frame<'_> {
        let size = self.bytes.len() as u32;
        self.bytes[4..8].copy_from_slice(&size.to_le_bytes());
        self.bytes[8..12].copy_from_slice(&self.count.to_le_bytes());
        Frame(&self.bytes)
    }

    #[inline]
    fn put(&mut self, data: &[u8]) -> io::Result<()> {
        if data.len() > self.max - self.bytes.len() {
            return Err(limit());
        }
        self.bytes.extend_from_slice(data);
        Ok(())
    }
    #[inline]
    fn byte(&mut self, v: u8) -> io::Result<()> {
        self.put(&[v])
    }
    fn len16(&mut self, n: usize) -> io::Result<()> {
        self.put(&u16::try_from(n).map_err(|_| limit())?.to_le_bytes())
    }

    fn literal(&mut self, s: &str) -> io::Result<()> {
        if s.len() < 127 {
            self.byte(s.len() as u8)?;
        } else {
            self.byte(127)?;
            self.put(&u32::try_from(s.len()).map_err(|_| limit())?.to_le_bytes())?;
        }
        self.put(s.as_bytes())
    }

    // Direct mapped, with a full byte comparison. A collision costs a new
    // definition, never a wrong match. Values don't evict schema strings.
    fn symbol(&mut self, s: &str) -> io::Result<()> {
        let b = s.as_bytes();
        if b.len() < 4 || b.len() > u16::MAX as usize {
            return self.literal(s);
        }
        let slot = (b[0] as usize ^ (b[b.len() - 1] as usize * 17) ^ b.len()) % SLOTS;
        let (start, end) = self.slots[slot];
        if &self.bytes[start..end] == b {
            return self.byte(192 + slot as u8);
        }
        self.byte(128 + slot as u8)?;
        self.len16(b.len())?;
        let start = self.bytes.len();
        self.put(b)?;
        self.slots[slot] = (start, self.bytes.len());
        Ok(())
    }

    fn time(&mut self, start: u64, time: u64) -> io::Result<()> {
        let delta = time.checked_sub(start).unwrap_or(u64::MAX);
        if delta < u32::MAX as u64 {
            self.put(&(delta as u32).to_le_bytes())
        } else {
            self.put(&u32::MAX.to_le_bytes())?;
            self.put(&time.to_le_bytes())
        }
    }

    fn attributes(&mut self, attrs: &[SpanAttribute]) -> io::Result<()> {
        self.len16(attrs.len())?;
        for attr in attrs {
            self.symbol(&attr.key)?;
            match &attr.value {
                SpanValue::String(v) => {
                    self.byte(0)?;
                    self.literal(v)?;
                }
                SpanValue::I64(v) => {
                    self.byte(1)?;
                    self.put(&v.to_le_bytes())?;
                }
                SpanValue::F64(v) => {
                    self.byte(2)?;
                    self.put(&v.to_le_bytes())?;
                }
                SpanValue::Bool(v) => self.byte(3 + u8::from(*v))?,
                SpanValue::Uuid(v) => {
                    self.byte(5)?;
                    self.put(v.as_bytes())?;
                }
            }
        }
        Ok(())
    }

    fn span(&mut self, s: &CompletedSpan) -> io::Result<()> {
        self.byte(7)?;
        self.put(s.trace_id.as_bytes())?;
        self.put(s.span_id.as_bytes())?;
        self.put(s.parent_span_id.as_bytes())?;
        self.symbol(&s.name)?;
        self.byte(match s.kind {
            SpanKind::Internal => 0,
            SpanKind::Server => 1,
            SpanKind::Client => 2,
            SpanKind::Producer => 3,
            SpanKind::Consumer => 4,
        })?;
        self.put(&s.start_time_ns.to_le_bytes())?;
        self.time(s.start_time_ns, s.end_time_ns)?;
        match &s.status {
            SpanStatus::Unset => self.byte(0)?,
            SpanStatus::Ok => self.byte(1)?,
            SpanStatus::Error { message } => {
                self.byte(2)?;
                self.literal(message)?;
            }
        }
        self.attributes(&s.attributes)?;
        self.len16(s.events.len())?;
        for event in &s.events {
            self.symbol(&event.name)?;
            self.time(s.start_time_ns, event.time_ns)?;
            self.attributes(&event.attributes)?;
        }
        Ok(())
    }
}

/// A single ordered connection with no internal queue, replay or background task.
/// On failure or cancellation a possibly partial stream is discarded. The next
/// call reconnects. Enforce backoff and a drop policy in the export worker.
pub struct Sender {
    endpoint: SocketAddr,
    deadline: Duration,
    stream: Option<TcpStream>,
}

impl Sender {
    /// Connect lazily. One nonzero timeout covers connect and the entire write.
    pub fn new(endpoint: SocketAddr, deadline: Duration) -> io::Result<Self> {
        if deadline.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "zero send timeout",
            ));
        }
        Ok(Self {
            endpoint,
            deadline,
            stream: None,
        })
    }

    /// Wait for the local TCP stack to accept a frame. This gives no remote
    /// acknowledgement. An error leaves delivery unknown, including on timeout.
    pub async fn send(&mut self, frame: Frame<'_>) -> io::Result<()> {
        let previous = self.stream.take();
        let stream = timeout(self.deadline, async {
            let mut socket = match previous {
                Some(stream) => stream,
                None => TcpStream::connect(self.endpoint).await?,
            };
            socket.write_all(frame.as_bytes()).await?;
            Ok::<_, io::Error>(socket)
        })
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
        self.stream = Some(stream);
        Ok(())
    }
}
