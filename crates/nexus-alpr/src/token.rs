//! Plate tokens: keyed hashes of the normalized text (SPEC-253).

use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::{PlateKey, PlateText};

/// Upper-cases ASCII and keeps A-Z and 0-9 only. `None` when nothing is left
/// or more than 16 characters are: that is not a read.
pub fn normalize(text: &str) -> Option<String> {
    let n: String = text
        .to_ascii_uppercase()
        .chars()
        .filter(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        .collect();
    (1..=16).contains(&n.len()).then_some(n)
}

/// Folds the characters a recogniser confuses onto one digit each.
pub fn fold(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            'O' | 'Q' | 'D' => '0',
            'I' | 'L' => '1',
            'B' => '8',
            'S' => '5',
            'Z' => '2',
            'G' => '6',
            c => c,
        })
        .collect()
}

/// `(plate_token, plate_token_folded)` for a normalized text, lower-case hex.
#[expect(clippy::expect_used, reason = "HMAC takes a key of any length")]
pub(crate) fn tokens(key: &PlateKey, normalized: &str) -> (String, String) {
    let mac = |label: &str, text: &str| {
        let mut m = Hmac::<Sha256>::new_from_slice(key.hmac.as_slice())
            .expect("HMAC takes a key of any length");
        m.update(label.as_bytes());
        m.update(text.as_bytes());
        hex::encode(m.finalize().into_bytes())
    };
    (mac("exact:", normalized), mac("folded:", &fold(normalized)))
}

/// What a plate list match needs of a read: the whole exact token in hex, as
/// in [`crate::SealedSighting::plate_token`], and the first 16 bytes of the
/// exact and the folded token. `None` when the text is not a read.
pub fn list_tokens(key: &PlateKey, text: &PlateText) -> Option<(String, [u8; 16], [u8; 16])> {
    let (exact, folded) = tokens(key, &normalize(text.expose())?);
    let first = |hex: &str| {
        let mut bytes = [0; 16];
        hex::decode_to_slice(hex.get(..32)?, &mut bytes).ok()?;
        Some(bytes)
    };
    let (e, f) = (first(&exact)?, first(&folded)?);
    Some((exact, e, f))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vectors;

    #[test]
    fn token_rows_reproduce_the_vectors() {
        let key = vectors::key();
        let file = vectors::file();
        let rows = file["tokens"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for row in rows {
            let normalized = normalize(row["raw"].as_str().unwrap());
            assert_eq!(normalized.as_deref(), row["normalized"].as_str());
            let normalized = normalized.unwrap();
            assert_eq!(fold(&normalized), row["folded"].as_str().unwrap());
            let (exact, folded) = tokens(&key, &normalized);
            assert_eq!(exact, row["plate_token"].as_str().unwrap());
            assert_eq!(folded, row["plate_token_folded"].as_str().unwrap());
        }
    }

    #[test]
    fn list_tokens_are_the_sightings_tokens() {
        let key = vectors::key();
        let file = vectors::file();
        for row in file["tokens"].as_array().unwrap() {
            let text = PlateText::new(row["raw"].as_str().unwrap().into());
            let (hex, exact, folded) = list_tokens(&key, &text).unwrap();
            let (want, want_folded) = (
                row["plate_token"].as_str().unwrap(),
                row["plate_token_folded"].as_str().unwrap(),
            );
            assert_eq!(hex, want);
            assert_eq!(hex::encode(exact), want[..32]);
            assert_eq!(hex::encode(folded), want_folded[..32]);
            let meta = crate::SightingMeta {
                sighting_id: String::new(),
                camera_id: 1,
                entity_local_id: String::new(),
                revision: 1,
                is_final: false,
                confidence: 0.9,
                plate_px_width: 140,
                bbox: [0; 4],
                frame_w: 1536,
                frame_h: 864,
                started_ts: String::new(),
                ts: String::new(),
                recogniser_model: String::new(),
            };
            let sealed = crate::sighting::build(&key, &text, meta).unwrap();
            assert_eq!(hex, sealed.plate_token);
        }
        for raw in file["not_a_read"].as_array().unwrap() {
            let text = PlateText::new(raw.as_str().unwrap().into());
            assert!(list_tokens(&key, &text).is_none(), "{raw}");
        }
    }

    #[test]
    fn not_a_read_rows_normalize_to_none() {
        let file = vectors::file();
        let rows = file["not_a_read"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for raw in rows {
            assert_eq!(normalize(raw.as_str().unwrap()), None, "{raw}");
        }
        // The longest text that is still a read.
        assert_eq!(
            normalize("abcdefghijklmnop").as_deref(),
            Some("ABCDEFGHIJKLMNOP")
        );
        // Non-ASCII letters and full-width digits are dropped, not folded.
        assert_eq!(
            (
                normalize("éb\u{FF11}\u{FF12}3-Ä").as_deref(),
                normalize("Ä\u{FF11}")
            ),
            (Some("B3"), None)
        );
    }
}
