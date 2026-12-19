//! Check the Arrow stream envelope before sending: some server versions read
//! only the first record batch. The engine still validates schema and data.

use crate::error::{Error, Result};

pub(super) fn check_batch(ipc: &[u8]) -> Result<()> {
    if single_batch(ipc) == Some(true) {
        Ok(())
    } else {
        Err(Error::InvalidInput("expected an Arrow IPC stream with exactly one record batch"))
    }
}

// Apache Arrow Columnar Format, IPC streaming protocol. Framing lengths
// include padding. Both the legacy prefix and the continuation token occur
// in the wild; an explicit EOS is optional at the end of a finite buffer.
fn single_batch(mut ipc: &[u8]) -> Option<bool> {
    let mut schema = false;
    let mut batch = false;
    while !ipc.is_empty() {
        let (prefix, rest) = ipc.split_first_chunk()?;
        let (len, rest) = if i32::from_le_bytes(*prefix) == -1 {
            rest.split_first_chunk()?
        } else {
            (prefix, rest)
        };
        let len = i32::from_le_bytes(*len);
        ipc = rest;
        if len == 0 {
            break;
        }
        let (metadata, rest) = ipc.split_at_checked(usize::try_from(len).ok()?)?;
        let (kind, body_len) = message(metadata)?;
        match kind {
            1 if !schema => schema = true,
            2 if schema && !batch => {} // DictionaryBatch
            3 if schema && !batch => batch = true,
            _ => return Some(false),
        }
        ipc = rest.get(body_len..)?;
    }
    Some(batch && ipc.is_empty())
}

// Read just the MessageHeader discriminator and bodyLength from Arrow's
// format/Message.fbs. A FlatBuffers vtable can be on either side of a table;
// a zero/default body length may be omitted from the vtable entirely.
fn message(metadata: &[u8]) -> Option<(u8, usize)> {
    let root = usize::try_from(u32::from_le_bytes(*metadata.first_chunk()?)).ok()?;
    let table = metadata.get(root..)?;
    let offset = i32::from_le_bytes(*table.first_chunk()?);
    let start = root.checked_add_signed(isize::try_from(offset).ok()?.checked_neg()?)?;
    let vtable = metadata.get(start..)?;
    let length = usize::from(u16::from_le_bytes(*vtable.first_chunk()?));
    let vtable = vtable.get(..length)?;
    let field = |pos: usize| -> Option<usize> {
        Some(usize::from(u16::from_le_bytes(*vtable.get(pos..)?.first_chunk()?)))
    };
    let kind = field(6)?;
    if kind == 0 {
        return None;
    }
    let body_len = match field(10) {
        Some(pos) if pos != 0 => {
            let bytes = *table.get(pos..)?.first_chunk()?;
            usize::try_from(i64::from_le_bytes(bytes)).ok()?
        }
        _ => 0,
    };
    Some((*table.get(kind)?, body_len))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Minimal Message envelopes. The test exercises framing only, not the
    // engine's interpretation of the embedded column data.
    fn envelope(kind: u8, body: &[u8]) -> Vec<u8> {
        let mut ipc = vec![0xff; 4];
        ipc.extend_from_slice(&32_i32.to_le_bytes());
        ipc.extend_from_slice(&[16, 0, 0, 0, 12, 0, 16, 0, 0, 0, 4, 0, 0, 0, 8, 0]);
        ipc.extend_from_slice(&[12, 0, 0, 0, kind, 0, 0, 0]);
        ipc.extend_from_slice(&i64::try_from(body.len()).unwrap().to_le_bytes());
        ipc.extend_from_slice(body);
        ipc
    }

    #[test]
    fn never_silently_inserts_only_the_first_batch() {
        let mut ipc = envelope(1, &[]);
        let batch = envelope(3, &[0xff; 8]);
        assert!(check_batch(&ipc).is_err());
        ipc.extend_from_slice(&batch);
        assert!(check_batch(&ipc[..ipc.len() - 1]).is_err());
        check_batch(&ipc).unwrap();
        let eos = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];
        let end = ipc.len();
        ipc.extend_from_slice(&eos);
        check_batch(&ipc).unwrap();
        ipc.extend_from_slice(&batch);
        assert!(check_batch(&ipc).is_err());
        ipc.truncate(end);
        ipc.extend_from_slice(&batch);
        assert!(check_batch(&ipc).is_err());
    }
}
