//! The sealed box, format 1 (SPEC-253): plate text encrypted to the org's
//! P-256 public key. The engine only seals; it never opens a box.

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use hkdf::Hkdf;
use p256::elliptic_curve::sec1::ToEncodedPoint;
use p256::{PublicKey, SecretKey};
use sha2::Sha256;

use crate::{AlprError, PlateKey};

const FORMAT: u8 = 1;
const INFO: &[u8] = b"nexus-plate-seal-v1";

/// Seals a normalized text with a fresh ephemeral key from the OS generator.
pub(crate) fn seal(key: &PlateKey, normalized: &str) -> Result<[u8; 98], AlprError> {
    seal_with(key, normalized, &SecretKey::random(&mut rand_core::OsRng))
}

fn seal_with(
    key: &PlateKey,
    normalized: &str,
    ephemeral: &SecretKey,
) -> Result<[u8; 98], AlprError> {
    let recipient = PublicKey::from_sec1_bytes(&key.seal_public)
        .map_err(|_| AlprError::Seal("key is not a valid P-256 point"))?;
    let ephemeral_public = ephemeral.public_key().to_encoded_point(false);
    let shared = p256::ecdh::diffie_hellman(ephemeral.to_nonzero_scalar(), recipient.as_affine());

    let mut salt = [0u8; 130];
    salt[..65].copy_from_slice(ephemeral_public.as_bytes());
    salt[65..].copy_from_slice(&key.seal_public);
    let mut aes_key = zeroize::Zeroizing::new([0u8; 32]);
    Hkdf::<Sha256>::new(Some(&salt), shared.raw_secret_bytes())
        .expand(INFO, aes_key.as_mut_slice())
        .map_err(|_| AlprError::Seal("key derivation failed"))?;

    let mut padded = zeroize::Zeroizing::new([0u8; 16]);
    let text = normalized.as_bytes();
    padded
        .get_mut(..text.len())
        .ok_or(AlprError::Seal("text longer than 16 bytes"))?
        .copy_from_slice(text);
    // A zero nonce is safe only because every box has its own ephemeral key,
    // so no AES key is ever used twice.
    let ciphertext = Aes256Gcm::new(aes_key.as_slice().into())
        .encrypt(&Nonce::default(), padded.as_slice())
        .map_err(|_| AlprError::Seal("encryption failed"))?;

    let mut sealed = [0u8; 98];
    sealed[0] = FORMAT;
    sealed[1..66].copy_from_slice(ephemeral_public.as_bytes());
    sealed[66..].copy_from_slice(&ciphertext);
    Ok(sealed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vectors;
    use base64::Engine as _;

    #[test]
    fn seal_cases_reproduce_the_vectors() {
        let key = vectors::key();
        let file = vectors::file();
        let cases = file["seal"]["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 2);
        for case in cases {
            let ephemeral = p256::SecretKey::from_bytes(
                &vectors::hex_field::<32>(&case["ephemeral_private_key_hex"]).into(),
            )
            .unwrap();
            let want = base64::engine::general_purpose::STANDARD
                .decode(case["sealed_b64"].as_str().unwrap())
                .unwrap();
            let sealed = seal_with(&key, case["normalized"].as_str().unwrap(), &ephemeral).unwrap();
            assert_eq!(sealed.to_vec(), want);
        }
    }

    #[test]
    fn two_seals_of_one_text_differ() {
        let key = vectors::key();
        let a = seal(&key, "ABC1234").unwrap();
        let b = seal(&key, "ABC1234").unwrap();
        assert_eq!((a[0], b[0]), (1, 1));
        assert_ne!(a, b);
    }

    #[test]
    fn a_seal_key_off_the_curve_is_an_error() {
        let mut key = vectors::key();
        key.seal_public = [4; 65];
        assert!(matches!(seal(&key, "ABC1234"), Err(AlprError::Seal(_))));
    }
}
