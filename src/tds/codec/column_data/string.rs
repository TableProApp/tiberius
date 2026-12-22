use crate::{
    error::Error,
    sql_read_bytes::SqlReadBytes,
    tds::{Collation, Context},
    ColumnData, VarLenType,
};

pub(crate) async fn decode<R>(
    src: &mut R,
    ty: VarLenType,
    len: usize,
    collation: Option<Collation>,
) -> crate::Result<ColumnData<'static>>
where
    R: SqlReadBytes + Unpin,
{
    use VarLenType::*;

    let Some(buf) = super::plp::decode(src, len).await? else {
        return Ok(ColumnData::String(None));
    };

    match ty {
        // Codepages other than UTF
        BigChar | BigVarChar => {
            let collation = collation
                .as_ref()
                .ok_or_else(|| Error::Protocol("string column missing collation".into()))?;

            code_page(src.context(), collation, buf, "invalid sequence")
        }
        // UTF-16
        _ => {
            if buf.len() % 2 != 0 {
                return Err(Error::Protocol("nvarchar: invalid plp length".into()));
            }

            utf16_value(src.context(), buf, || {
                Error::Protocol("nvarchar: invalid UTF-16 sequence".into())
            })
        }
    }
}

/// An XML value's UTF-16 text, decoded strictly whatever the connection's
/// lossy or undecodable settings: the server validates XML.
pub(crate) async fn decode_xml<R>(src: &mut R, len: usize) -> crate::Result<Option<String>>
where
    R: SqlReadBytes + Unpin,
{
    let Some(buf) = super::plp::decode(src, len).await? else {
        return Ok(None);
    };

    if buf.len() % 2 != 0 {
        return Err(Error::Protocol("nvarchar: invalid plp length".into()));
    }

    utf16(&buf)
        .map(Some)
        .ok_or_else(|| Error::Protocol("nvarchar: invalid UTF-16 sequence".into()))
}

/// A `CHAR`, `VARCHAR` or `TEXT` value from its collation's code page. A byte
/// sequence the code page does not define reads as its bytes or lossily when
/// the connection asked for either, and fails the read otherwise.
pub(crate) fn code_page(
    context: &Context,
    collation: &Collation,
    bytes: Vec<u8>,
    strict_error: &'static str,
) -> crate::Result<ColumnData<'static>> {
    let codec = collation.codec()?;

    // Lossy without the bytes option decodes once, as the strict pass would
    // only be thrown away on a bad sequence.
    if context.lossy_codepage() && !context.undecodable_strings_as_bytes() {
        return Ok(ColumnData::String(Some(codec.decode_lossy(&bytes).into())));
    }

    match codec.decode(&bytes) {
        Some(text) => Ok(ColumnData::String(Some(text.into()))),
        None if context.undecodable_strings_as_bytes() => {
            Ok(ColumnData::UndecodedString(bytes.into()))
        }
        None => Err(Error::Encoding(strict_error.into())),
    }
}

/// An `NCHAR`, `NVARCHAR` or `NTEXT` value from its UTF-16LE bytes, whose
/// length the caller has checked is even. SQL Server stores unchecked UCS-2,
/// so a value can hold a lone surrogate: it reads as its bytes or lossily
/// when the connection asked for either, and as `strict_error` otherwise.
pub(crate) fn utf16_value(
    context: &Context,
    bytes: Vec<u8>,
    strict_error: impl FnOnce() -> Error,
) -> crate::Result<ColumnData<'static>> {
    if context.lossy_utf16() && !context.undecodable_strings_as_bytes() {
        return Ok(ColumnData::String(Some(
            char::decode_utf16(code_units(&bytes))
                .map(|unit| unit.unwrap_or(char::REPLACEMENT_CHARACTER))
                .collect::<String>()
                .into(),
        )));
    }

    match utf16(&bytes) {
        Some(text) => Ok(ColumnData::String(Some(text.into()))),
        None if context.undecodable_strings_as_bytes() => {
            Ok(ColumnData::UndecodedString(bytes.into()))
        }
        None => Err(strict_error()),
    }
}

// Straight from the byte pairs, without an intermediate `Vec<u16>`.
fn utf16(bytes: &[u8]) -> Option<String> {
    char::decode_utf16(code_units(bytes))
        .collect::<Result<String, _>>()
        .ok()
}

fn code_units(bytes: &[u8]) -> impl Iterator<Item = u16> + '_ {
    let (pairs, _) = bytes.as_chunks::<2>();
    pairs.iter().map(|pair| u16::from_le_bytes(*pair))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql_read_bytes::test_utils::IntoSqlReadBytes;
    use bytes::{BufMut, BytesMut};

    // Lossy NVARCHAR decoding replaces an unpaired surrogate with U+FFFD.
    #[tokio::test]
    async fn nvarchar_lossy_replaces_lone_surrogate() {
        let mut buf = BytesMut::new();
        buf.put_u16_le(2); // fixed-size PLP length prefix
        buf.put_u16_le(0xD800); // unpaired high surrogate

        let mut reader = buf.into_sql_read_bytes();
        reader.context_mut().set_lossy_utf16(true);
        let value = decode(&mut reader, VarLenType::NVarchar, 40, None)
            .await
            .expect("lossy nvarchar must decode malformed UTF-16");
        assert_eq!(value, ColumnData::String(Some("\u{fffd}".into())));
    }

    // With undecodable strings read as bytes, a lone surrogate arrives as the
    // code units the server sent, whatever the lossy setting, and a valid
    // value still reads as text.
    #[tokio::test]
    async fn nvarchar_with_a_lone_surrogate_reads_as_its_bytes() {
        for lossy in [false, true] {
            let mut buf = BytesMut::new();
            buf.put_u16_le(4);
            buf.put_u16_le(0xD800);
            buf.put_u16_le(0x0078);
            buf.put_u16_le(2);
            buf.put_u16_le(0xFFFD);

            let mut reader = buf.into_sql_read_bytes();
            reader.context_mut().set_lossy_utf16(lossy);
            reader.context_mut().set_undecodable_strings_as_bytes(true);
            let value = decode(&mut reader, VarLenType::NVarchar, 40, None)
                .await
                .unwrap();
            assert_eq!(
                value,
                ColumnData::UndecodedString(vec![0x00, 0xD8, 0x78, 0x00].into())
            );
            let stored = decode(&mut reader, VarLenType::NChar, 40, None)
                .await
                .unwrap();
            assert_eq!(stored, ColumnData::String(Some("\u{fffd}".into())));
        }
    }

    // A varchar byte its code page leaves undefined arrives as the bytes,
    // whatever the lossy setting.
    #[tokio::test]
    async fn varchar_with_an_undefined_byte_reads_as_its_bytes() {
        for lossy in [false, true] {
            let mut buf = BytesMut::new();
            buf.put_u16_le(3);
            buf.put_slice(&[0x41, 0xA0, 0x42]); // 0xA0 is no character in code page 932

            let mut reader = buf.into_sql_read_bytes();
            reader.context_mut().set_lossy_codepage(lossy);
            reader.context_mut().set_undecodable_strings_as_bytes(true);
            let value = decode(
                &mut reader,
                VarLenType::BigVarChar,
                40,
                Some(Collation::new(0x0411, 0)),
            )
            .await
            .unwrap();
            assert_eq!(
                value,
                ColumnData::UndecodedString(vec![0x41, 0xA0, 0x42].into())
            );
        }
    }

    #[tokio::test]
    async fn xml_stays_strict_with_undecodable_strings_as_bytes() {
        let mut buf = BytesMut::new();
        buf.put_u16_le(2);
        buf.put_u16_le(0xD800);

        let mut reader = buf.into_sql_read_bytes();
        reader.context_mut().set_undecodable_strings_as_bytes(true);
        let err = decode_xml(&mut reader, 40).await.unwrap_err();
        assert!(matches!(err, Error::Protocol(_)));
    }

    // Strict is the default: an unpaired surrogate is a protocol error.
    #[tokio::test]
    async fn nvarchar_strict_rejects_lone_surrogate() {
        let mut buf = BytesMut::new();
        buf.put_u16_le(2);
        buf.put_u16_le(0xD800);

        let err = decode(
            &mut buf.into_sql_read_bytes(),
            VarLenType::NVarchar,
            40,
            None,
        )
        .await
        .expect_err("strict nvarchar must reject malformed UTF-16");
        assert!(matches!(err, Error::Protocol(_)));
    }

    // A BigVarChar (non-UTF codepage) value with the collation omitted by the
    // server must return a protocol error rather than panicking on `unwrap`.
    #[tokio::test]
    async fn decode_bigvarchar_missing_collation_errors() {
        let mut buf = BytesMut::new();
        buf.put_u16_le(2); // fixed-size PLP length prefix
        buf.put_slice(&[0x41, 0x42]); // "AB" in an 8-bit codepage

        let err = decode(
            &mut buf.into_sql_read_bytes(),
            VarLenType::BigVarChar,
            2,
            None,
        )
        .await
        .expect_err("missing collation must error, not panic");

        match err {
            Error::Protocol(msg) => {
                assert!(
                    msg.contains("missing collation"),
                    "unexpected protocol message: {msg}"
                );
            }
            other => panic!("expected a protocol error, got {other:?}"),
        }
    }
}
