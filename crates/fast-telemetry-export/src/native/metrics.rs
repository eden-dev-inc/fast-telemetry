use std::io;

use fast_telemetry::{
    DistributionSnapshot, ExportMetrics, HistogramSnapshot, MetricKind, MetricLabels, MetricMeta,
    MetricVisitor,
};

use super::{Encoder, limit};

// Visitor callbacks cannot return errors. Latch the first and never expose
// partial output. In particular, never block on I/O under a series read lock.
struct Metrics<'e> {
    encoder: &'e mut Encoder,
    result: io::Result<()>,
}

impl Encoder {
    pub(super) fn visit(&mut self, metrics: &(impl ExportMetrics + ?Sized)) -> io::Result<()> {
        let mut visitor = Metrics {
            encoder: self,
            result: Ok(()),
        };
        metrics.visit_metrics(&mut visitor);
        visitor.result
    }

    fn metadata(
        &mut self,
        tag: u8,
        meta: MetricMeta<'_>,
        labels: MetricLabels<'_>,
    ) -> io::Result<()> {
        self.byte(tag)?;
        self.byte(match meta.kind {
            MetricKind::Counter => 0,
            MetricKind::Gauge => 1,
            MetricKind::Histogram => 2,
            MetricKind::Distribution => 3,
            MetricKind::SampledTimer => 4,
        })?;
        self.symbol(meta.name)?;
        self.symbol(meta.help)?;
        self.byte(u8::from(meta.unit.is_some()))?;
        if let Some(unit) = meta.unit {
            self.symbol(unit)?;
        }
        self.len16(labels.iter().len())?;
        for label in labels.iter() {
            self.symbol(label.name)?;
            self.literal(label.value)?;
        }
        Ok(())
    }

    fn optional_bound(&mut self, value: Option<u64>) -> io::Result<()> {
        self.byte(u8::from(value.is_some()))?;
        if let Some(v) = value {
            self.put(&v.to_le_bytes())?;
        }
        Ok(())
    }

    // Snapshot traits give us a callback, not a length. Patch the count after
    // one traversal so the payload and count describe the same bucket visit.
    fn buckets<const N: usize>(
        &mut self,
        visit: impl FnOnce(&mut dyn FnMut([u8; N], u64)),
    ) -> io::Result<()> {
        let at = self.bytes.len();
        self.len16(0)?;
        let mut n = 0u16;
        let mut result = Ok(());
        visit(&mut |bound, count| {
            if result.is_err() {
                return;
            }
            let Some(next) = n.checked_add(1) else {
                result = Err(limit());
                return;
            };
            n = next;
            result = self
                .put(&bound)
                .and_then(|()| self.put(&count.to_le_bytes()));
        });
        result?;
        self.bytes[at..at + 2].copy_from_slice(&n.to_le_bytes());
        Ok(())
    }
}

impl Metrics<'_> {
    fn record(
        &mut self,
        tag: u8,
        meta: MetricMeta<'_>,
        labels: MetricLabels<'_>,
        write: impl FnOnce(&mut Encoder) -> io::Result<()>,
    ) {
        if self.result.is_err() {
            return;
        }
        self.result = self
            .encoder
            .metadata(tag, meta, labels)
            .and_then(|()| write(self.encoder));
        if self.result.is_ok() {
            self.encoder.count += 1;
        }
    }
}

impl MetricVisitor for Metrics<'_> {
    fn counter(&mut self, m: MetricMeta<'_>, l: MetricLabels<'_>, v: i64) {
        self.record(1, m, l, |e| e.put(&v.to_le_bytes()));
    }
    fn gauge_i64(&mut self, m: MetricMeta<'_>, l: MetricLabels<'_>, v: i64) {
        self.record(2, m, l, |e| e.put(&v.to_le_bytes()));
    }
    fn gauge_f64(&mut self, m: MetricMeta<'_>, l: MetricLabels<'_>, v: f64) {
        self.record(3, m, l, |e| e.put(&v.to_le_bytes()));
    }
    fn histogram(&mut self, m: MetricMeta<'_>, l: MetricLabels<'_>, v: &dyn HistogramSnapshot) {
        self.record(4, m, l, |e| {
            e.put(&v.count().to_le_bytes())?;
            e.put(&v.sum().to_le_bytes())?;
            e.buckets(|push| v.visit_buckets(&mut |bound, count| push(bound.to_le_bytes(), count)))
        });
    }
    fn distribution(
        &mut self,
        m: MetricMeta<'_>,
        l: MetricLabels<'_>,
        v: &dyn DistributionSnapshot,
    ) {
        self.record(5, m, l, |e| {
            e.put(&v.count().to_le_bytes())?;
            e.put(&v.sum().to_le_bytes())?;
            e.put(&v.zero_count().to_le_bytes())?;
            e.optional_bound(v.min())?;
            e.optional_bound(v.max())?;
            e.buckets(|push| {
                v.visit_positive_buckets(&mut |index, count| push(index.to_le_bytes(), count))
            })
        });
    }
    fn dynamic_overflow(&mut self, m: MetricMeta<'_>, count: u64) {
        self.record(6, m, MetricLabels::none(), |e| e.put(&count.to_le_bytes()));
    }
}
