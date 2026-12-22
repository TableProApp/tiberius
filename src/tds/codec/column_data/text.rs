use crate::{error::Error, sql_read_bytes::SqlReadBytes, tds::Collation, ColumnData};

pub(crate) async fn decode<R>(
    src: &mut R,
    collation: Option<Collation>,
) -> crate::Result<ColumnData<'static>>
where
    R: SqlReadBytes + Unpin,
{
    let ptr_len = src.read_u8().await? as usize;

    if ptr_len == 0 {
        return Ok(ColumnData::String(None));
    }

    // Skip the text pointer (packet-aware bulk read into a throwaway buffer).
    let mut ptr = Vec::new();
    crate::sql_read_bytes::read_bytes_into(src, &mut ptr, ptr_len, super::MAX_PREALLOC).await?;

    src.read_i32_le().await?; // days
    src.read_u32_le().await?; // second fractions

    match collation {
        // TEXT
        Some(collation) => {
            // An unknown collation fails before a large value is buffered.
            collation.codec()?;
            let text_len = src.read_u32_le().await? as usize;
            let mut buf = Vec::new();
            crate::sql_read_bytes::read_bytes_into(src, &mut buf, text_len, super::MAX_PREALLOC)
                .await?;

            super::string::code_page(src.context(), &collation, buf, "invalid sequence")
        }
        // NTEXT
        None => {
            let byte_len = src.read_u32_le().await? as usize;
            // NTEXT is UTF-16: the byte length must be even. An odd length would
            // desync the stream (the final `read_u16_le` would consume a byte
            // from the next field), so reject it as a protocol error.
            if !byte_len.is_multiple_of(2) {
                return Err(Error::Protocol(
                    format!("ntext: odd byte length {byte_len} is invalid").into(),
                ));
            }
            // Bulk-read the raw UTF-16LE bytes, then decode them as u16 code
            // units (like string.rs), instead of one packet-aware u16 per poll.
            let mut raw = Vec::new();
            crate::sql_read_bytes::read_bytes_into(src, &mut raw, byte_len, super::MAX_PREALLOC)
                .await?;

            super::string::utf16_value(src.context(), raw, || Error::Utf16)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql_read_bytes::test_utils::IntoSqlReadBytes;
    use bytes::{BufMut, BytesMut};

    #[tokio::test]
    async fn decode_null_when_ptr_len_zero() {
        let mut buf = BytesMut::new();
        buf.put_u8(0);

        let data = decode(&mut buf.into_sql_read_bytes(), None).await.unwrap();
        assert_eq!(data, ColumnData::String(None));
    }

    #[tokio::test]
    async fn decode_ntext_reads_utf16_payload() {
        let mut buf = BytesMut::new();
        buf.put_u8(1); // ptr_len
        buf.put_u8(0xAA); // pointer byte (ignored)
        buf.put_i32_le(0); // days
        buf.put_u32_le(0); // second fractions
        buf.put_u32_le(4); // byte length of the UTF-16 text (2 chars)
        buf.put_u16_le('h' as u16);
        buf.put_u16_le('i' as u16);

        let data = decode(&mut buf.into_sql_read_bytes(), None).await.unwrap();
        assert_eq!(data, ColumnData::String(Some("hi".into())));
    }

    #[tokio::test]
    async fn decode_ntext_rejects_odd_byte_length() {
        // An odd UTF-16 byte length must be a protocol error, not a desync.
        let mut buf = BytesMut::new();
        buf.put_u8(1); // ptr_len
        buf.put_u8(0xAA); // pointer byte (ignored)
        buf.put_i32_le(0); // days
        buf.put_u32_le(0); // second fractions
        buf.put_u32_le(3); // odd byte length
        buf.put_u16_le('h' as u16);
        buf.put_u8(0);

        let err = decode(&mut buf.into_sql_read_bytes(), None)
            .await
            .expect_err("odd ntext length must be rejected");
        assert!(matches!(err, Error::Protocol(_)));
    }

    #[tokio::test]
    async fn decode_ntext_lossy_replaces_lone_surrogate() {
        let mut buf = BytesMut::new();
        buf.put_u8(1); // ptr_len
        buf.put_u8(0xAA); // pointer byte (ignored)
        buf.put_i32_le(0); // days
        buf.put_u32_le(0); // second fractions
        buf.put_u32_le(2); // byte length (one lone surrogate)
        buf.put_u16_le(0xD800); // unpaired high surrogate

        let mut reader = buf.into_sql_read_bytes();
        reader.context_mut().set_lossy_utf16(true);
        let data = decode(&mut reader, None).await.unwrap();
        assert_eq!(data, ColumnData::String(Some("\u{fffd}".into())));
    }

    #[tokio::test]
    async fn decode_ntext_strict_rejects_lone_surrogate() {
        let mut buf = BytesMut::new();
        buf.put_u8(1);
        buf.put_u8(0xAA);
        buf.put_i32_le(0);
        buf.put_u32_le(0);
        buf.put_u32_le(2);
        buf.put_u16_le(0xD800);

        // Default (strict) context: malformed UTF-16 must error.
        let err = decode(&mut buf.into_sql_read_bytes(), None)
            .await
            .expect_err("strict ntext must reject malformed UTF-16");
        assert!(matches!(err, Error::Utf16));
    }

    #[tokio::test]
    async fn decode_ntext_lossy_still_rejects_odd_length() {
        // The odd-length framing guard fires even when lossy decoding is on.
        let mut buf = BytesMut::new();
        buf.put_u8(1);
        buf.put_u8(0xAA);
        buf.put_i32_le(0);
        buf.put_u32_le(0);
        buf.put_u32_le(3); // odd byte length
        buf.put_u16_le('h' as u16);
        buf.put_u8(0);

        let mut reader = buf.into_sql_read_bytes();
        reader.context_mut().set_lossy_utf16(true);
        let err = decode(&mut reader, None)
            .await
            .expect_err("odd ntext length must be rejected even when lossy");
        assert!(matches!(err, Error::Protocol(_)));
    }

    #[tokio::test]
    async fn decode_text_uses_collation_encoding() {
        let mut buf = BytesMut::new();
        buf.put_u8(1); // ptr_len
        buf.put_u8(0xAA);
        buf.put_i32_le(0);
        buf.put_u32_le(0);
        buf.put_u32_le(2); // 2 raw bytes in codepage encoding
        buf.put_slice(b"hi");

        let collation = crate::tds::Collation::new(0x0409, 0); // WINDOWS_1252
        let data = decode(&mut buf.into_sql_read_bytes(), Some(collation))
            .await
            .unwrap();
        assert_eq!(data, ColumnData::String(Some("hi".into())));
    }
}
