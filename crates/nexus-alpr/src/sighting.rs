//! One plate sighting, ready for the spool and the wire: tokens and the
//! sealed box, never the text (SPEC-253).

use base64::Engine as _;

use crate::{seal, token, PlateKey, PlateText};

/// What the worker knows about a sighting besides its text.
#[derive(Debug, Clone, PartialEq)]
pub struct SightingMeta {
    /// UUIDv7, the same for every revision of one sighting.
    pub sighting_id: String,
    pub camera_id: u64,
    pub entity_local_id: String,
    pub revision: u64,
    pub is_final: bool,
    pub confidence: f64,
    pub plate_px_width: u32,
    /// x, y, w, h in the analysis frame.
    pub bbox: [u32; 4],
    pub frame_w: u32,
    pub frame_h: u32,
    /// RFC 3339.
    pub started_ts: String,
    /// RFC 3339.
    pub ts: String,
    pub recogniser_model: String,
}

/// A sighting as the wire's `PlateSighting` carries it. It holds no text.
#[derive(Debug, Clone, PartialEq)]
pub struct SealedSighting {
    pub sighting_id: String,
    pub camera_id: u64,
    pub entity_local_id: String,
    pub revision: u64,
    pub is_final: bool,
    pub plate_token: String,
    pub plate_token_folded: String,
    pub token_key_version: u64,
    /// Standard base64 of the 98-byte sealed box.
    pub plate_text_sealed_b64: String,
    pub confidence: f64,
    pub plate_px_width: u64,
    pub bbox: Vec<u64>,
    pub frame_w: u64,
    pub frame_h: u64,
    pub started_ts: String,
    pub ts: String,
    pub recogniser_model: String,
}

/// Tokens and seals a read. `None` when the text is not a read or sealing
/// fails. This is the only way a read leaves the crate.
pub fn build(key: &PlateKey, text: &PlateText, meta: SightingMeta) -> Option<SealedSighting> {
    let normalized = token::normalize(text.expose())?;
    let sealed = seal::seal(key, &normalized).ok()?;
    let (plate_token, plate_token_folded) = token::tokens(key, &normalized);
    Some(SealedSighting {
        sighting_id: meta.sighting_id,
        camera_id: meta.camera_id,
        entity_local_id: meta.entity_local_id,
        revision: meta.revision,
        is_final: meta.is_final,
        plate_token,
        plate_token_folded,
        token_key_version: key.version.into(),
        plate_text_sealed_b64: base64::engine::general_purpose::STANDARD.encode(sealed),
        confidence: meta.confidence,
        plate_px_width: meta.plate_px_width.into(),
        bbox: meta.bbox.map(u64::from).to_vec(),
        frame_w: meta.frame_w.into(),
        frame_h: meta.frame_h.into(),
        started_ts: meta.started_ts,
        ts: meta.ts,
        recogniser_model: meta.recogniser_model,
    })
}

impl From<SealedSighting> for nexus_cloud_protocol::v1::PlateSighting {
    fn from(s: SealedSighting) -> Self {
        Self {
            sighting_id: s.sighting_id,
            camera_id: s.camera_id,
            entity_local_id: s.entity_local_id,
            revision: s.revision,
            is_final: s.is_final,
            plate_token: s.plate_token,
            plate_token_folded: s.plate_token_folded,
            token_key_version: s.token_key_version,
            plate_text_sealed_b64: s.plate_text_sealed_b64,
            confidence: s.confidence,
            plate_px_width: s.plate_px_width,
            bbox: s.bbox,
            frame_w: s.frame_w,
            frame_h: s.frame_h,
            started_ts: s.started_ts,
            ts: s.ts,
            recogniser_model: s.recogniser_model,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vectors;

    fn meta() -> SightingMeta {
        SightingMeta {
            sighting_id: "0190f0a0-0000-7000-8000-000000000001".into(),
            camera_id: 4,
            entity_local_id: "e-1".into(),
            revision: 2,
            is_final: true,
            confidence: 0.95,
            plate_px_width: 140,
            bbox: [10, 20, 140, 40],
            frame_w: 1536,
            frame_h: 864,
            started_ts: "2026-01-01T00:00:00Z".into(),
            ts: "2026-01-01T00:00:01Z".into(),
            recogniser_model: "rec-test".into(),
        }
    }

    #[test]
    fn build_on_a_vector_row_gives_its_tokens() {
        let key = vectors::key();
        let file = vectors::file();
        let row = &file["tokens"][1];
        let text = PlateText::new(row["raw"].as_str().unwrap().into());
        let s = build(&key, &text, meta()).unwrap();
        assert_eq!(s.plate_token, row["plate_token"].as_str().unwrap());
        assert_eq!(
            s.plate_token_folded,
            row["plate_token_folded"].as_str().unwrap()
        );
        assert_eq!(s.token_key_version, 3);
        // base64 of 98 bytes: 33 groups of 4 characters.
        assert_eq!(s.plate_text_sealed_b64.len(), 132);
        assert_eq!(s.bbox, vec![10, 20, 140, 40]);
        assert_eq!(
            (s.sighting_id.as_str(), s.revision),
            (meta().sighting_id.as_str(), 2)
        );
    }

    #[test]
    fn build_refuses_what_is_not_a_read() {
        let key = vectors::key();
        let file = vectors::file();
        let rows = file["not_a_read"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for raw in rows {
            let text = PlateText::new(raw.as_str().unwrap().into());
            assert_eq!(build(&key, &text, meta()), None, "{raw}");
        }
    }

    #[test]
    fn sealed_sighting_debug_hides_the_text() {
        let key = vectors::key();
        let text = PlateText::new("MARKERQX9".into());
        let s = build(&key, &text, meta()).unwrap();
        let shown = format!("{s:?}");
        assert!(!shown.contains("MARKERQX9"), "{shown}");
    }
}
