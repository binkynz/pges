//! The source's position in the WAL and the token that carries it.

use pges_core::lsn;

use crate::source;

const TOKEN_LEN: usize = 8;

pub(super) fn encode_token(lsn: lsn::Lsn) -> Vec<u8> {
    if lsn == lsn::Lsn::ZERO {
        return Vec::new();
    }

    lsn.get().to_be_bytes().to_vec()
}

/// An empty token means none: nothing was delivered before it was stored.
pub(super) fn decode_token(token: &[u8]) -> Result<Option<lsn::Lsn>, source::SourceError> {
    if token.is_empty() {
        return Ok(None);
    }

    let bytes: [u8; TOKEN_LEN] = token.try_into().map_err(|_| {
        source::SourceError::Invalid(format!(
            "a logical token has {TOKEN_LEN} bytes, not {}",
            token.len()
        ))
    })?;
    Ok(Some(lsn::Lsn::new(u64::from_be_bytes(bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_round_trip_and_empty_means_none() {
        let lsn = lsn::Lsn::new(0x16_B374_D848);
        assert_eq!(decode_token(&encode_token(lsn)).unwrap(), Some(lsn));
        assert_eq!(encode_token(lsn).len(), TOKEN_LEN);
        assert_eq!(encode_token(lsn::Lsn::ZERO), Vec::<u8>::new());
        assert_eq!(decode_token(&[]).unwrap(), None);
        assert!(matches!(
            decode_token(&[1, 2, 3]),
            Err(source::SourceError::Invalid(_))
        ));
    }
}
