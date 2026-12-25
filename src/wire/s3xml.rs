//! Zero-allocation single-pass `memchr`-accelerated S3 XML parsers.

use anyhow::{Context, Result, ensure};
use std::borrow::Cow;

/// 8-byte SWAR byte search (100% safe Rust, portable across x86_64 and aarch64).
#[inline]
fn find_byte(haystack: &[u8], needle: u8) -> Option<usize> {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let splat = u64::from(needle) * LO;
    let mut offset = 0;
    let (chunks, remainder) = haystack.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        let x = word ^ splat;
        let mask = x.wrapping_sub(LO) & !x & HI;
        if mask != 0 {
            return Some(offset + (mask.trailing_zeros() / 8) as usize);
        }
        offset += 8;
    }
    for (i, &b) in remainder.iter().enumerate() {
        if b == needle {
            return Some(offset + i);
        }
    }
    None
}

#[inline]
fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    let first = *needle.first()?;
    let mut offset = 0;
    while offset + needle.len() <= haystack.len() {
        let rel = find_byte(&haystack[offset..], first)?;
        let pos = offset + rel;
        if pos + needle.len() <= haystack.len() && &haystack[pos..pos + needle.len()] == needle {
            return Some(pos);
        }
        offset = pos + 1;
    }
    None
}

/// Unescape XML character entities (`&amp;`, `&lt;`, `&gt;`, `&quot;`, `&apos;`, `&#...;`, `&#x...;`).
/// Borrows zero-copy whenever no `&` is present.
#[inline]
pub fn unescape_xml(raw: &[u8]) -> Result<Cow<'_, str>> {
    let text = std::str::from_utf8(raw).context("invalid UTF-8 in S3 XML")?;
    if find_byte(raw, b'&').is_none() {
        return Ok(Cow::Borrowed(text));
    }
    unescape_xml_slow(text)
}

#[cold]
fn unescape_xml_slow(text: &str) -> Result<Cow<'_, str>> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        rest = &rest[amp + 1..];
        let semi = rest.find(';').context("unterminated XML entity")?;
        let entity = &rest[..semi];
        match entity {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            s if s.starts_with("#x") || s.starts_with("#X") => {
                let code = u32::from_str_radix(&s[2..], 16).context("invalid hex XML entity")?;
                out.push(char::from_u32(code).context("invalid unicode XML entity")?);
            }
            s if s.starts_with('#') => {
                let code: u32 = s[1..].parse().context("invalid decimal XML entity")?;
                out.push(char::from_u32(code).context("invalid unicode XML entity")?);
            }
            _ => anyhow::bail!("unsupported XML entity &{entity};"),
        }
        rest = &rest[semi + 1..];
    }
    out.push_str(rest);
    Ok(Cow::Owned(out))
}

#[inline]
fn extract_tag<'a>(buf: &'a [u8], open: &[u8], close: &[u8]) -> Option<(&'a [u8], &'a [u8])> {
    let start = find_subslice(buf, open)?;
    let val_start = start + open.len();
    let end_rel = find_subslice(&buf[val_start..], close)?;
    let val = &buf[val_start..val_start + end_rel];
    let after = &buf[val_start + end_rel + close.len()..];
    Some((val, after))
}

#[inline]
fn parse_i64_bytes(mut raw: &[u8]) -> Result<i64> {
    while let Some((&b, rest)) = raw.split_first() {
        if b.is_ascii_whitespace() {
            raw = rest;
        } else {
            break;
        }
    }
    while let Some((&b, rest)) = raw.split_last() {
        if b.is_ascii_whitespace() {
            raw = rest;
        } else {
            break;
        }
    }
    ensure!(!raw.is_empty(), "empty XML integer");
    let mut val = 0i64;
    for &b in raw {
        ensure!(b.is_ascii_digit(), "invalid XML integer");
        val = val
            .checked_mul(10)
            .and_then(|v| v.checked_add(i64::from(b - b'0')))
            .context("XML integer overflow")?;
    }
    Ok(val)
}

pub struct ListPageMeta<'a> {
    pub is_truncated: bool,
    pub next_continuation_token: Option<Cow<'a, str>>,
    pub count: usize,
}

/// Single-pass `memchr`-driven S3 `ListBucketResult` XML parser.
/// Invokes `on_object(raw_key_bytes_or_unescaped, size)` for each `<Contents>` entry.
/// Fast path passes raw key bytes (zero UTF-8 scan if caller compares against known-UTF-8 expected key!)
/// whenever no `&` XML entity appears in the key.
pub fn parse_list_v2_raw<'a>(
    xml: &'a [u8],
    mut on_object: impl FnMut(Cow<'a, [u8]>, i64) -> Result<()>,
) -> Result<ListPageMeta<'a>> {
    let mut pos = 0usize;
    let mut saw_root = false;
    let mut is_truncated = false;
    let mut next_token: Option<&'a [u8]> = None;
    let mut count = 0usize;
    let mut in_contents = false;
    let mut cur_key: Option<&'a [u8]> = None;
    let mut cur_size: Option<i64> = None;

    while pos < xml.len() {
        let Some(rel) = find_byte(&xml[pos..], b'<') else {
            break;
        };
        pos += rel + 1;
        if pos >= xml.len() {
            break;
        }
        let b0 = xml[pos];
        if b0 == b'/' {
            // Closing tag
            let rest = &xml[pos + 1..];
            if in_contents && rest.starts_with(b"Contents>") {
                let key_raw = cur_key.take().context("listing missing key")?;
                let size = cur_size.take().context("listing missing size")?;
                in_contents = false;
                count += 1;
                let key = if find_byte(key_raw, b'&').is_none() {
                    Cow::Borrowed(key_raw)
                } else {
                    Cow::Owned(unescape_xml(key_raw)?.into_owned().into_bytes())
                };
                on_object(key, size)?;
                pos += 1 + b"Contents>".len();
            } else if let Some(gt) = find_byte(rest, b'>') {
                pos += 1 + gt + 1;
            } else {
                break;
            }
            continue;
        }
        if b0 == b'?' || b0 == b'!' {
            if let Some(gt) = find_byte(&xml[pos..], b'>') {
                pos += gt + 1;
            } else {
                break;
            }
            continue;
        }

        let rest = &xml[pos..];
        if in_contents {
            if rest.starts_with(b"Key>") {
                let val_start = pos + 4;
                let end_rel = find_byte(&xml[val_start..], b'<').context("unterminated <Key>")?;
                cur_key = Some(&xml[val_start..val_start + end_rel]);
                // Advance past `</Key>`
                let after_lt = val_start + end_rel;
                if xml[after_lt..].starts_with(b"</Key>") {
                    pos = after_lt + 6;
                } else {
                    pos = after_lt;
                }
                continue;
            }
            if rest.starts_with(b"Size>") {
                let val_start = pos + 5;
                let end_rel = find_byte(&xml[val_start..], b'<').context("unterminated <Size>")?;
                cur_size = Some(parse_i64_bytes(&xml[val_start..val_start + end_rel])?);
                let after_lt = val_start + end_rel;
                if xml[after_lt..].starts_with(b"</Size>") {
                    pos = after_lt + 7;
                } else {
                    pos = after_lt;
                }
                continue;
            }
        } else {
            match b0 {
                b'C' if rest.starts_with(b"Contents>") => {
                    in_contents = true;
                    cur_key = None;
                    cur_size = None;
                    pos += b"Contents>".len();
                    continue;
                }
                b'I' if rest.starts_with(b"IsTruncated>") => {
                    let val_start = pos + b"IsTruncated>".len();
                    let end_rel =
                        find_byte(&xml[val_start..], b'<').context("unterminated <IsTruncated>")?;
                    is_truncated = xml[val_start..val_start + end_rel].trim_ascii() == b"true";
                    pos = val_start + end_rel;
                    continue;
                }
                b'N' if rest.starts_with(b"NextContinuationToken>") => {
                    let val_start = pos + b"NextContinuationToken>".len();
                    let end_rel = find_byte(&xml[val_start..], b'<')
                        .context("unterminated <NextContinuationToken>")?;
                    next_token = Some(&xml[val_start..val_start + end_rel]);
                    pos = val_start + end_rel;
                    continue;
                }
                b'L' if rest.starts_with(b"ListBucketResult") => {
                    saw_root = true;
                }
                _ => {}
            }
        }

        if let Some(gt) = find_byte(rest, b'>') {
            pos += gt + 1;
        } else {
            break;
        }
    }

    ensure!(saw_root, "invalid ListObjectsV2 XML response");
    ensure!(!in_contents, "unterminated <Contents>");
    let next_continuation_token = if is_truncated {
        next_token.map(unescape_xml).transpose()?
    } else {
        None
    };

    Ok(ListPageMeta {
        is_truncated,
        next_continuation_token,
        count,
    })
}

/// Convenience wrapper returning UTF-8 `Cow<'a, str>` keys.
pub fn parse_list_v2<'a>(
    xml: &'a [u8],
    mut on_object: impl FnMut(Cow<'a, str>, i64) -> Result<()>,
) -> Result<ListPageMeta<'a>> {
    parse_list_v2_raw(xml, |key_bytes, size| {
        let key = match key_bytes {
            Cow::Borrowed(b) => Cow::Borrowed(std::str::from_utf8(b).context("invalid UTF-8 key")?),
            Cow::Owned(v) => Cow::Owned(String::from_utf8(v).context("invalid UTF-8 key")?),
        };
        on_object(key, size)
    })
}

/// Extract `<UploadId>...</UploadId>` from `InitiateMultipartUploadResult`.
pub fn parse_upload_id(xml: &[u8]) -> Result<String> {
    let (raw, _) =
        extract_tag(xml, b"<UploadId>", b"</UploadId>").context("missing multipart upload id")?;
    let id = unescape_xml(raw)?;
    ensure!(!id.is_empty(), "empty multipart upload id");
    Ok(id.into_owned())
}

/// Check that `CompleteMultipartUpload` succeeded. S3 can send 200 before it knows the outcome, so
/// only a whole `CompleteMultipartUploadResult` document counts.
pub fn check_complete_multipart(xml: &[u8]) -> Result<()> {
    // S3 may pad the start with whitespace to keep the connection alive.
    let text = std::str::from_utf8(xml)
        .context("invalid CompleteMultipartUpload response")?
        .trim();
    let doc =
        roxmltree::Document::parse(text).context("invalid CompleteMultipartUpload response")?;
    let root = doc.root_element();
    let field = |name| {
        root.children()
            .find(|node| node.tag_name().name() == name)
            .and_then(|node| node.text())
            .unwrap_or_default()
    };
    match root.tag_name().name() {
        "CompleteMultipartUploadResult" => Ok(()),
        "Error" => anyhow::bail!(
            "CompleteMultipartUpload failed: {} {}",
            field("Code"),
            field("Message")
        ),
        other => anyhow::bail!("unexpected CompleteMultipartUpload response <{other}>"),
    }
}

/// Write XML-escaped text (for `<ETag>` inside `CompleteMultipartUpload`).
pub fn push_xml_escaped(out: &mut Vec<u8>, text: &str) {
    for b in text.bytes() {
        match b {
            b'&' => out.extend_from_slice(b"&amp;"),
            b'<' => out.extend_from_slice(b"&lt;"),
            b'>' => out.extend_from_slice(b"&gt;"),
            _ => out.push(b),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_list_v2_with_entities_and_continuation() -> Result<()> {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bench</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok&amp;1</NextContinuationToken>
  <Contents>
    <Key>s3anvil/run/0000000000000000</Key>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <ETag>"abc"</ETag>
    <Size>4096</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Size>123</Size>
    <Key>a&amp;b&lt;c&gt;&#65;&#x42;</Key>
  </Contents>
</ListBucketResult>"#;
        let mut items = Vec::new();
        let meta = parse_list_v2(xml, |k, s| {
            items.push((k.into_owned(), s));
            Ok(())
        })?;
        assert!(meta.is_truncated);
        assert_eq!(meta.next_continuation_token.as_deref(), Some("tok&1"));
        assert_eq!(meta.count, 2);
        assert_eq!(
            items,
            vec![
                ("s3anvil/run/0000000000000000".to_owned(), 4096),
                ("a&b<c>AB".to_owned(), 123),
            ]
        );
        Ok(())
    }

    #[test]
    fn swar_find_byte_matches_all_positions() {
        for len in 0..=25 {
            let mut buf = vec![b'a'; len];
            assert_eq!(find_byte(&buf, b'<'), None);
            for pos in 0..len {
                buf[pos] = b'<';
                assert_eq!(find_byte(&buf, b'<'), Some(pos));
                buf[pos] = b'a';
            }
        }
    }

    #[test]
    fn parses_upload_id_and_detects_delayed_complete_error() -> Result<()> {
        let xml = b"<InitiateMultipartUploadResult><UploadId>up-123&amp;4</UploadId></InitiateMultipartUploadResult>";
        assert_eq!(parse_upload_id(xml)?, "up-123&4");
        check_complete_multipart(
            b"  \n<?xml version=\"1.0\"?><CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ETag>\"x\"</ETag></CompleteMultipartUploadResult>",
        )?;
        for failed in [
            &b""[..],
            b"  \n",
            b"<html><body>Bad Gateway</body></html>",
            b"<CompleteMultipartUploadResult><ETag>",
            b"<Error xmlns=\"x\"><Code>InternalError</Code></Error>",
        ] {
            assert!(check_complete_multipart(failed).is_err());
        }
        let error = check_complete_multipart(
            b"<Error><Code>InternalError</Code><Message>boom</Message></Error>",
        )
        .unwrap_err();
        assert!(error.to_string().ends_with("InternalError boom"), "{error}");
        Ok(())
    }
}
