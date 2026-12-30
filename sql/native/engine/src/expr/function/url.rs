// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `parse_url` trên URL thông dụng, theo `UrlExpressionEvalUtils.scala`.
//! URL không chắc thì JVM tính cả batch bằng `java.net.URI`.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;

use super::encoding::strings;
use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::Binary;

    match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::ParseUrl, [Binary, Binary] | [Binary, Binary, Binary], Binary) => {}
        _ => return Err(call.unsupported()),
    }
    Ok(call.null_intolerant(true, ParseUrl))
}

/// Các phần của một URL dạng `scheme://authority/path?query#fragment`.
#[derive(Debug, PartialEq)]
struct Url<'a> {
    scheme: &'a [u8],
    authority: &'a [u8],
    userinfo: Option<&'a [u8]>,
    host: &'a [u8],
    path: &'a [u8],
    query: Option<&'a [u8]>,
    fragment: Option<&'a [u8]>,
}

/// Mọi ký tự thuộc `extra`, chữ, số, dấu không dành riêng hoặc là `%XX`.
fn legal(text: &[u8], extra: &[u8]) -> bool {
    let mut at = 0;
    while let Some(&byte) = text.get(at) {
        if byte == b'%' {
            let escaped = text.get(at + 1..at + 3);
            if !escaped.is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit)) {
                return false;
            }
            at += 3;
        } else if byte.is_ascii_alphanumeric()
            || b"-_.!~*'()".contains(&byte)
            || extra.contains(&byte)
        {
            at += 1;
        } else {
            return false;
        }
    }
    true
}

fn is_ipv4(host: &[u8]) -> bool {
    let parts: Vec<&[u8]> = host.split(|&b| b == b'.').collect();
    parts.len() == 4
        && parts.iter().all(|part| {
            (1..=3).contains(&part.len())
                && part.iter().all(u8::is_ascii_digit)
                && part
                    .iter()
                    .fold(0_u32, |n, &b| n * 10 + u32::from(b - b'0'))
                    <= 255
        })
}

/// Tên máy chặt hơn Java: nhãn cuối phải bắt đầu bằng chữ cái.
fn is_hostname(host: &[u8]) -> bool {
    let host = host.strip_suffix(b".").unwrap_or(host);
    let mut last_starts_alpha = false;
    for label in host.split(|&b| b == b'.') {
        let (Some(first), Some(last)) = (label.first(), label.last()) else {
            return false;
        };
        if *first == b'-' || *last == b'-' {
            return false;
        }
        if !label
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return false;
        }
        last_starts_alpha = first.is_ascii_alphabetic();
    }
    last_starts_alpha
}

/// `None` khi không chắc Java tách URL giống như ở đây.
fn parse(url: &[u8]) -> Option<Url<'_>> {
    let colon = url.iter().position(|&b| b == b':')?;
    let (scheme, rest) = (url.get(..colon)?, url.get(colon + 1..)?);
    if !scheme.first()?.is_ascii_alphabetic()
        || !scheme
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b"+-.".contains(&b))
    {
        return None;
    }
    let rest = rest.strip_prefix(b"//")?;
    let end = rest
        .iter()
        .position(|b| b"/?#".contains(b))
        .unwrap_or(rest.len());
    let (authority, mut tail) = rest.split_at(end);
    let mut fragment = None;
    if let Some(at) = tail.iter().position(|&b| b == b'#') {
        fragment = Some(tail.get(at + 1..)?);
        tail = tail.get(..at)?;
    }
    let mut query = None;
    if let Some(at) = tail.iter().position(|&b| b == b'?') {
        query = Some(tail.get(at + 1..)?);
        tail = tail.get(..at)?;
    }
    let path = tail;
    let uric: &[u8] = b";/?:@&=+$,";
    if !legal(path, b"/:@&=+$,;")
        || !query.is_none_or(|text| legal(text, uric))
        || !fragment.is_none_or(|text| legal(text, uric))
    {
        return None;
    }
    let (userinfo, server) = match authority.iter().position(|&b| b == b'@') {
        Some(at) => {
            let userinfo = authority.get(..at)?;
            if userinfo.is_empty() || !legal(userinfo, b";:&=+$,") {
                return None;
            }
            (Some(userinfo), authority.get(at + 1..)?)
        }
        None => (None, authority),
    };
    let host = match server.iter().position(|&b| b == b':') {
        Some(at) => {
            let port = server.get(at + 1..)?;
            if !(1..=9).contains(&port.len()) || !port.iter().all(u8::is_ascii_digit) {
                return None;
            }
            server.get(..at)?
        }
        None => server,
    };
    if !is_ipv4(host) && !is_hostname(host) {
        return None;
    }
    Some(Url {
        scheme,
        authority,
        userinfo,
        host,
        path,
        query,
        fragment,
    })
}

/// Ghi giá trị của một phần, trả false khi kết quả là SQL NULL.
fn extract(url: &Url<'_>, part: &[u8], out: &mut Vec<u8>) -> bool {
    let value = match part {
        b"HOST" => Some(url.host),
        b"PATH" => Some(url.path),
        b"QUERY" => url.query,
        b"REF" => url.fragment,
        b"PROTOCOL" => Some(url.scheme),
        b"AUTHORITY" => Some(url.authority),
        b"USERINFO" => url.userinfo,
        b"FILE" => {
            out.extend_from_slice(url.path);
            if let Some(query) = url.query {
                out.push(b'?');
                out.extend_from_slice(query);
            }
            return true;
        }
        _ => None,
    };
    match value {
        Some(value) => {
            out.extend_from_slice(value);
            true
        }
        None => false,
    }
}

/// Như mẫu `(&|^)key=([^&]*)` khi khoá không chứa ký tự đặc biệt của biểu thức chính quy.
fn query_value<'a>(query: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    query
        .split(|&b| b == b'&')
        .find_map(|pair| pair.strip_prefix(key)?.strip_prefix(b"="))
}

#[derive(Debug)]
struct ParseUrl;

impl Kernel for ParseUrl {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let urls = args[0].as_binary::<i32>();
        let parts = args[1].as_binary::<i32>();
        let keys = args.get(2).map(|keys| keys.as_binary::<i32>());
        strings(urls.len(), nulls, |row, out| {
            let part = parts.value(row);
            let Some(keys) = keys else {
                let url = parse(urls.value(row)).ok_or(KernelError::Host)?;
                return Ok(extract(&url, part, out));
            };
            // Có khoá mà phần khác QUERY thì Spark trả null trước cả khi đọc URL.
            if part != b"QUERY" {
                return Ok(false);
            }
            let url = parse(urls.value(row)).ok_or(KernelError::Host)?;
            let Some(query) = url.query else {
                return Ok(false);
            };
            let key = keys.value(row);
            if !key
                .iter()
                .all(|&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                return Err(KernelError::Host);
            }
            match query_value(query, key) {
                Some(value) => {
                    out.extend_from_slice(value);
                    Ok(true)
                }
                None => Ok(false),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(url: &str, name: &str) -> Option<String> {
        let mut out = Vec::new();
        let url = parse(url.as_bytes())?;
        extract(&url, name.as_bytes(), &mut out).then(|| String::from_utf8(out).unwrap())
    }

    // Theo ví dụ của ParseUrl trong urlExpressions.scala.
    #[test]
    fn vi_du_cua_spark() {
        let url = "http://spark.apache.org/path?query=1";
        assert_eq!(part(url, "HOST").as_deref(), Some("spark.apache.org"));
        assert_eq!(part(url, "QUERY").as_deref(), Some("query=1"));
        assert_eq!(part(url, "FILE").as_deref(), Some("/path?query=1"));
        assert_eq!(query_value(b"query=1", b"query"), Some(&b"1"[..]));
        assert_eq!(query_value(b"a=1&&ab=2", b"b"), None);
    }

    #[test]
    fn day_du_cac_phan() {
        let url = "HTTP://user@10.0.0.1:80?a=%20#";
        assert_eq!(part(url, "PROTOCOL").as_deref(), Some("HTTP"));
        assert_eq!(part(url, "USERINFO").as_deref(), Some("user"));
        assert_eq!(part(url, "AUTHORITY").as_deref(), Some("user@10.0.0.1:80"));
        assert_eq!(part(url, "PATH").as_deref(), Some(""));
        assert_eq!(part(url, "REF").as_deref(), Some(""));
        assert_eq!(part(url, "host"), None);
    }

    #[test]
    fn url_khong_chac_thi_de_jvm() {
        for url in [
            "inva lid://spark.apache.org/path",
            "http://a_b.com",
            "http://[::1]/",
            "http://1.2.3.256/",
            "file:///tmp",
            "mailto:someone",
            "http://a.com/%zz",
            "http://a.com:/",
            "/relative",
        ] {
            assert_eq!(parse(url.as_bytes()), None, "{url}");
        }
    }
}
