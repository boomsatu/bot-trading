use aes_gcm::{
    Aes256Gcm, KeyInit, Nonce,
    aead::{Aead, generic_array::GenericArray},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};

use crate::error::{AppError, AppResult};

pub fn encrypt_aes256_gcm(plaintext: &str, key_b64: &str) -> AppResult<String> {
    let key = decode_key(key_b64)?;
    let cipher = Aes256Gcm::new(GenericArray::from_slice(&key));
    let nonce_bytes = rand::random::<[u8; 12]>();
    let nonce = Nonce::from_slice(&nonce_bytes);

    let ciphertext = cipher
        .encrypt(nonce, plaintext.as_bytes())
        .map_err(|error| AppError::Internal(error.to_string()))?;

    let mut combined = nonce_bytes.to_vec();
    combined.extend(ciphertext);

    Ok(STANDARD.encode(combined))
}

pub fn decrypt_aes256_gcm(ciphertext_b64: &str, key_b64: &str) -> AppResult<String> {
    let key = decode_key(key_b64)?;
    let cipher = Aes256Gcm::new(GenericArray::from_slice(&key));
    let combined = STANDARD
        .decode(ciphertext_b64)
        .map_err(|error| AppError::InvalidInput(error.to_string()))?;

    if combined.len() < 13 {
        return Err(AppError::InvalidInput(
            "ciphertext must contain nonce and payload".to_string(),
        ));
    }

    let (nonce_bytes, ciphertext) = combined.split_at(12);
    let plaintext = cipher
        .decrypt(Nonce::from_slice(nonce_bytes), ciphertext)
        .map_err(|error| AppError::Internal(error.to_string()))?;

    String::from_utf8(plaintext).map_err(|error| AppError::Serialization(error.to_string()))
}

fn decode_key(key_b64: &str) -> AppResult<[u8; 32]> {
    let decoded = STANDARD
        .decode(key_b64)
        .map_err(|error| AppError::InvalidInput(error.to_string()))?;

    if decoded.len() != 32 {
        return Err(AppError::InvalidInput(
            "encryption key must decode to exactly 32 bytes".to_string(),
        ));
    }

    let mut key = [0_u8; 32];
    key.copy_from_slice(&decoded);
    Ok(key)
}

#[cfg(test)]
mod tests {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    use super::{decrypt_aes256_gcm, encrypt_aes256_gcm};

    #[test]
    fn encrypt_then_decrypt_round_trip() {
        let key = STANDARD.encode([7_u8; 32]);
        let ciphertext = encrypt_aes256_gcm("top-secret", &key).expect("encryption should work");
        let plaintext = decrypt_aes256_gcm(&ciphertext, &key).expect("decryption should work");
        assert_eq!(plaintext, "top-secret");
    }
}
