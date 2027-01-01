//! SPEC-273: the log line for a newly marked track. Alone in its binary: a
//! test on another thread could reach the log call first and have it cached
//! as disabled.
#![allow(clippy::unwrap_used)]

use std::fmt::Debug;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nexus_config::UnmovedObjectConfig;
use nexus_tracker::UnmovedObjectFilter;
use nexus_types::{BBox, Frame, PixelFormat, TrackedObject};
use tracing::field::{Field, Visit};
use tracing::span;

/// Keeps the fields of every log line.
struct Lines(Arc<Mutex<Vec<String>>>);

struct Fields(String);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0 += &format!("{}={value:?} ", field.name());
    }
}

impl tracing::Subscriber for Lines {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

#[test]
fn a_marked_track_is_logged_once_with_its_average_confidence() {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let _subscriber = tracing::subscriber::set_default(Lines(lines.clone()));
    let mut filter = UnmovedObjectFilter::new(UnmovedObjectConfig::default());
    let t0 = Instant::now();
    let standing = BBox {
        x1: 200.0,
        y1: 80.0,
        x2: 250.0,
        y2: 200.0,
    };
    // Marked at 120 s, released when the average reaches 0.5 at 241 s, and
    // marked again at 242 s.
    let marked: Vec<u64> = (0..=250)
        .filter(|&age| {
            let frame = Frame {
                camera_id: 7,
                frame_id: age,
                captured_at: chrono::Utc::now(),
                captured_mono: t0 + Duration::from_secs(age),
                width: 512,
                height: 288,
                format: PixelFormat::Rgb24,
                data: Arc::new(vec![]),
                trace_id: String::new(),
            };
            let mut objects = [TrackedObject {
                track_id: 1,
                label: "person".into(),
                confidence: if (121..=241).contains(&age) {
                    0.75
                } else {
                    0.25
                },
                bbox: standing,
                detection_bbox: Some(standing),
                age_frames: age as u32 + 1,
                age_ms: age * 1000,
                attributes: Default::default(),
            }];
            filter.classify(&frame, &mut objects).marked == 1
        })
        .collect();

    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("avg_confidence=0.25 "), "{lines:?}");
    assert_eq!(marked, (120..=240).chain(242..=250).collect::<Vec<_>>());
}
