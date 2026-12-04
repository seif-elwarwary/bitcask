use std::io::{Error, ErrorKind, Result};

pub const HEADER_SIZE: usize = 21;
pub const FLAG_STANDARD: u8 = 0x00;
pub const FLAG_TOMBSTONE: u8 = 0x01;

/// An on-disk record with an IEEE CRC32 over the header fields and payload.
pub struct Entry {
    pub timestamp: u64,
    pub flags: u8,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

impl Entry {
    pub(crate) fn verify_header_and_crc(buf: &[u8]) -> Result<(usize, usize, u8)> {
        if buf.len() < HEADER_SIZE {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                "buffer shorter than 21-byte header",
            ));
        }

        let stored_crc = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let computed_crc = crc32fast::hash(&buf[4..]);
        if stored_crc != computed_crc {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "CRC32 checksum mismatch",
            ));
        }

        let key_len = u32::from_le_bytes(buf[12..16].try_into().unwrap()) as usize;
        let val_len = u32::from_le_bytes(buf[16..20].try_into().unwrap()) as usize;
        let flags = buf[20];

        if flags != FLAG_STANDARD && flags != FLAG_TOMBSTONE {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("unknown entry flag: {flags:#x}"),
            ));
        }

        let expected_len = HEADER_SIZE
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "record length overflow"))?;

        if buf.len() != expected_len {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "buffer length does not match header lengths",
            ));
        }

        Ok((key_len, val_len, flags))
    }

    pub fn decode_key_and_flags(buf: &[u8]) -> Result<(Vec<u8>, u8)> {
        let (key, flags) = Self::decode_key_slice_and_flags(buf)?;
        Ok((key.to_vec(), flags))
    }

    pub(crate) fn decode_key_slice_and_flags(buf: &[u8]) -> Result<(&[u8], u8)> {
        let (key_len, _, flags) = Self::verify_header_and_crc(buf)?;
        Ok((&buf[HEADER_SIZE..HEADER_SIZE + key_len], flags))
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        self.encode_into(&mut buf)?;
        Ok(buf)
    }

    pub(crate) fn encode_into(&self, buf: &mut Vec<u8>) -> Result<u32> {
        Self::encode_parts_into(self.timestamp, self.flags, &self.key, &self.value, buf)
    }

    pub(crate) fn encode_parts_into(
        timestamp: u64,
        flags: u8,
        key: &[u8],
        value: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<u32> {
        let key_len = u32::try_from(key.len())
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "key exceeds u32::MAX"))?;
        let val_len = u32::try_from(value.len())
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "value exceeds u32::MAX"))?;

        let total_len = HEADER_SIZE
            .checked_add(key.len())
            .and_then(|n| n.checked_add(value.len()))
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "record length overflow"))?;

        let record_len = u32::try_from(total_len)
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "encoded record exceeds u32::MAX"))?;

        let start = buf.len();
        buf.try_reserve(total_len).map_err(Error::other)?;

        buf.extend_from_slice(&[0u8; 4]);
        buf.extend_from_slice(&timestamp.to_le_bytes());
        buf.extend_from_slice(&key_len.to_le_bytes());
        buf.extend_from_slice(&val_len.to_le_bytes());
        buf.push(flags);
        buf.extend_from_slice(key);
        buf.extend_from_slice(value);

        let crc = crc32fast::hash(&buf[start + 4..]);
        buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());

        Ok(record_len)
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        let (key_len, val_len, flags) = Self::verify_header_and_crc(buf)?;
        let timestamp = u64::from_le_bytes(buf[4..12].try_into().unwrap());

        let key_end = HEADER_SIZE + key_len;
        let key = buf[HEADER_SIZE..key_end].to_vec();
        let value = buf[key_end..key_end + val_len].to_vec();

        Ok(Self {
            timestamp,
            flags,
            key,
            value,
        })
    }
}
