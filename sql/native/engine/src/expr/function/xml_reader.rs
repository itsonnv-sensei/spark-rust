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

//! Tách XML theo một tập con chặt, chỗ nào không chắc giống trình đọc của Java thì bỏ.

use std::borrow::Cow;

/// Số lớp thẻ tối đa, giữ đệ quy trong ngăn xếp nhỏ của task.
const MAX_DEPTH: usize = 64;
/// Ba giới hạn dưới đây thấp hơn nhiều so với giới hạn mặc định của JAXP.
const MAX_ATTRIBUTES: usize = 100;
const MAX_NAME: usize = 200;
const MAX_REFERENCES: usize = 1000;

/// Khoảng trắng của XML.
const SPACES: [char; 4] = [' ', '\t', '\n', '\r'];

#[derive(Debug)]
pub(super) struct Element<'a> {
    pub(super) name: &'a str,
    pub(super) attributes: Vec<(&'a str, String)>,
    pub(super) children: Vec<Node<'a>>,
}

#[derive(Debug)]
pub(super) enum Node<'a> {
    Element(Element<'a>),
    /// Chữ liền nhau đã gộp, không bao giờ rỗng.
    Text(String),
}

#[derive(Debug)]
pub(super) struct Document<'a> {
    pub(super) root: Element<'a>,
    /// Có CDATA, DOM giữ thành nút riêng khác StAX.
    pub(super) cdata: bool,
}

/// Chuỗi chỉ gồm khoảng trắng XML, như `Characters.isWhiteSpace`.
pub(super) fn is_space(text: &str) -> bool {
    text.trim_start_matches(SPACES).is_empty()
}

/// Ký tự được nhận. Ký tự điều khiển hiếm gặp và hai mã cuối BMP thì để Spark xét.
fn allowed(c: char) -> bool {
    !matches!(c, '\u{0}'..='\u{8}' | '\u{B}' | '\u{C}' | '\u{E}'..='\u{1F}'
        | '\u{7F}'..='\u{9F}' | '\u{FFFE}' | '\u{FFFF}')
}

/// Kiểm UTF-8 và ký tự, đổi CRLF và CR thành LF như XML 1.0 quy định.
pub(super) fn normalize(bytes: &[u8]) -> Option<Cow<'_, str>> {
    let text = std::str::from_utf8(bytes).ok()?;
    if text.starts_with('\u{FEFF}') || !text.chars().all(allowed) {
        return None;
    }
    if !text.contains('\r') {
        return Some(Cow::Borrowed(text));
    }
    Some(Cow::Owned(text.replace("\r\n", "\n").replace('\r', "\n")))
}

/// Đọc cả tài liệu đã qua `normalize`, None khi sai cú pháp hoặc không chắc.
pub(super) fn parse(text: &str) -> Option<Document<'_>> {
    let mut reader = Reader {
        text,
        position: 0,
        references: 0,
        cdata: false,
    };
    reader.declaration()?;
    reader.outside()?;
    if !reader.eat("<") {
        return None;
    }
    let root = reader.element(1)?;
    reader.outside()?;
    if !reader.rest().is_empty() {
        return None;
    }
    Some(Document {
        root,
        cdata: reader.cdata,
    })
}

struct Reader<'a> {
    text: &'a str,
    position: usize,
    references: usize,
    cdata: bool,
}

impl<'a> Reader<'a> {
    fn rest(&self) -> &'a str {
        self.text.get(self.position..).unwrap_or_default()
    }

    fn eat(&mut self, token: &str) -> bool {
        let found = self.rest().starts_with(token);
        if found {
            self.position += token.len();
        }
        found
    }

    /// Bỏ qua khoảng trắng, trả true nếu có bỏ.
    fn spaces(&mut self) -> bool {
        let rest = self.rest();
        let skipped = rest.len() - rest.trim_start_matches(SPACES).len();
        self.position += skipped;
        skipped > 0
    }

    /// Lấy chữ tới trước `end` rồi nuốt luôn `end`.
    fn until(&mut self, end: &str) -> Option<&'a str> {
        let rest = self.rest();
        let at = rest.find(end)?;
        self.position += at + end.len();
        rest.get(..at)
    }

    /// Tên chỉ gồm ASCII và không có tiền tố không gian tên.
    fn name(&mut self) -> Option<&'a str> {
        let rest = self.rest();
        let length = rest
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
            .count();
        let name = rest.get(..length)?;
        let first = name.bytes().next()?;
        if length > MAX_NAME || !(first.is_ascii_alphabetic() || first == b'_') {
            return None;
        }
        self.position += length;
        Some(name)
    }

    /// Phần sau dấu `&`: năm thực thể định sẵn hoặc tham chiếu ký tự.
    fn reference(&mut self) -> Option<char> {
        self.references += 1;
        if self.references > MAX_REFERENCES {
            return None;
        }
        let body = self.until(";")?;
        let code = match body {
            "amp" => return Some('&'),
            "lt" => return Some('<'),
            "gt" => return Some('>'),
            "apos" => return Some('\''),
            "quot" => return Some('"'),
            _ => body.strip_prefix('#')?,
        };
        let (digits, radix) = match code.strip_prefix('x') {
            Some(digits) => (digits, 16),
            None => (code, 10),
        };
        // `from_str_radix` nhận cả dấu cộng nên phải kiểm chữ số trước
        if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
            return None;
        }
        let value = u32::from_str_radix(digits, radix).ok()?;
        char::from_u32(value).filter(|&c| allowed(c))
    }

    /// Giá trị thuộc tính, xuống dòng và tab viết thẳng thành dấu cách.
    fn attribute_value(&mut self) -> Option<String> {
        let quote = if self.eat("\"") {
            '"'
        } else if self.eat("'") {
            '\''
        } else {
            return None;
        };
        let mut value = String::new();
        loop {
            let next = self.rest().chars().next()?;
            self.position += next.len_utf8();
            match next {
                c if c == quote => return Some(value),
                '<' => return None,
                '&' => value.push(self.reference()?),
                '\t' | '\n' => value.push(' '),
                c => value.push(c),
            }
        }
    }

    /// Một phần tử, con trỏ đứng ngay sau dấu `<`.
    fn element(&mut self, depth: usize) -> Option<Element<'a>> {
        if depth > MAX_DEPTH {
            return None;
        }
        let mut element = Element {
            name: self.name()?,
            attributes: Vec::new(),
            children: Vec::new(),
        };
        loop {
            let spaced = self.spaces();
            if self.eat("/>") {
                return Some(element);
            }
            if self.eat(">") {
                break;
            }
            if !spaced || element.attributes.len() >= MAX_ATTRIBUTES {
                return None;
            }
            let key = self.name()?;
            if key == "xmlns" || element.attributes.iter().any(|(k, _)| *k == key) {
                return None;
            }
            self.spaces();
            if !self.eat("=") {
                return None;
            }
            self.spaces();
            let value = self.attribute_value()?;
            element.attributes.push((key, value));
        }
        self.content(&mut element, depth)?;
        Some(element)
    }

    /// Phần sau thẻ mở tới hết thẻ đóng.
    fn content(&mut self, element: &mut Element<'a>, depth: usize) -> Option<()> {
        let mut text = String::new();
        // Đoạn chữ hiện tại có phần lấy từ CDATA
        let mut marked = false;
        loop {
            let rest = self.rest();
            let plain = rest.find(['<', '&'])?;
            let chunk = rest.get(..plain)?;
            if chunk.contains("]]>") {
                return None;
            }
            text.push_str(chunk);
            self.position += plain;
            if self.eat("&") {
                text.push(self.reference()?);
                continue;
            }
            if self.eat("<![CDATA[") {
                text.push_str(self.until("]]>")?);
                marked = true;
                self.cdata = true;
                continue;
            }
            // Hai trình đọc StAX có thể coi CDATA rỗng hay toàn khoảng trắng khác nhau
            if marked && is_space(&text) {
                return None;
            }
            marked = false;
            if !text.is_empty() {
                element.children.push(Node::Text(std::mem::take(&mut text)));
            }
            if self.eat("</") {
                if self.name()? != element.name {
                    return None;
                }
                self.spaces();
                return self.eat(">").then_some(());
            }
            if !self.eat("<") {
                return None;
            }
            // Chú thích và PI trong phần tử rơi vào đây và bị tên thẻ từ chối
            let child = self.element(depth + 1)?;
            element.children.push(Node::Element(child));
        }
    }

    /// Khai báo XML ở đầu tài liệu, chỉ nhận bản 1.0 và bảng mã UTF-8.
    fn declaration(&mut self) -> Option<()> {
        if !self.eat("<?xml") {
            return Some(());
        }
        if !self.spaces() || self.pseudo("version")? != "1.0" {
            return None;
        }
        let mut spaced = self.spaces();
        if spaced && self.rest().starts_with("encoding") {
            if !self.pseudo("encoding")?.eq_ignore_ascii_case("utf-8") {
                return None;
            }
            spaced = self.spaces();
        }
        if spaced && self.rest().starts_with("standalone") {
            if !matches!(self.pseudo("standalone")?, "yes" | "no") {
                return None;
            }
            self.spaces();
        }
        self.eat("?>").then_some(())
    }

    /// Cặp `tên="giá trị"` trong khai báo XML.
    fn pseudo(&mut self, name: &str) -> Option<&'a str> {
        if !self.eat(name) {
            return None;
        }
        self.spaces();
        if !self.eat("=") {
            return None;
        }
        self.spaces();
        if self.eat("\"") {
            self.until("\"")
        } else if self.eat("'") {
            self.until("'")
        } else {
            None
        }
    }

    /// Khoảng trắng và chú thích ngoài phần tử gốc.
    fn outside(&mut self) -> Option<()> {
        loop {
            self.spaces();
            if !self.eat("<!--") {
                return Some(());
            }
            // Trong chú thích, hai dấu gạch liền nhau chỉ được là phần đóng
            self.until("--")?;
            if !self.eat(">") {
                return None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(element: &Element) -> String {
        let attributes: String = element
            .attributes
            .iter()
            .map(|(key, value)| format!(" {key}={value}"))
            .collect();
        let children: String = element
            .children
            .iter()
            .map(|child| match child {
                Node::Element(inner) => render(inner),
                Node::Text(text) => format!("'{text}'"),
            })
            .collect();
        format!("({}{attributes}{children})", element.name)
    }

    fn read(text: &str) -> Option<String> {
        let text = normalize(text.as_bytes())?;
        parse(&text).map(|document| render(&document.root))
    }

    /// Theo XML 1.0 và `StaxXmlParserUtils.factory`, nơi bật gộp CDATA với chữ.
    #[test]
    fn the_thuoc_tinh_thuc_the_va_cdata() {
        let good = |text: &str, wanted: &str| assert_eq!(read(text).as_deref(), Some(wanted));
        good("<a><b>1</b><b>2</b></a>", "(a(b'1')(b'2'))");
        good(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><!-- x --><a x='1&amp;2'>\
             &lt;&#65;&#x42;<![CDATA[<c>]]></a>  ",
            "(a x=1&2'<AB<c>')",
        );
        good("<a>\r\n x\r</a>", "(a'\n x\n')");
        good("<a x=\"p\tq\r\n\" y = '&#10;'/>", "(a x=p q  y=\n)");
        good("<a >é &gt; &apos;&quot;</a >", "(a'é > '\"')");
        good("<a>  </a>", "(a'  ')");
        good("<a></a>", "(a)");
    }

    #[test]
    fn cho_khong_chac_thi_bo() {
        for text in [
            "",
            "a",
            "<a>",
            "<a></b>",
            "<a><b></a></b>",
            "<!DOCTYPE a><a/>",
            "<a>&nbsp;</a>",
            "<n:a/>",
            "<a xmlns=\"u\"/>",
            "<a x=\"1\" x=\"2\"/>",
            "<a x=\"1\"y=\"2\"/>",
            "<a x=\"<\"/>",
            "<a>]]></a>",
            "<a><!-- c --></a>",
            "<a><?p?></a>",
            "<a/><b/>",
            "<a/>x",
            " <?xml version=\"1.0\"?><a/>",
            "<?xml-stylesheet href=\"x\"?><a/>",
            "<?xml version=\"1.1\"?><a/>",
            "<?xml version=\"1.0\" encoding=\"latin1\"?><a/>",
            "<a>&#0;</a>",
            "<a>&#X41;</a>",
            "<a>&#+65;</a>",
            "<a><![CDATA[]]></a>",
            "<a><![CDATA[ ]]></a>",
            "<1a/>",
            "<é/>",
            "<a>\u{1}</a>",
            "\u{FEFF}<a/>",
            "<!----->--><a/>",
        ] {
            assert_eq!(read(text), None, "{text}");
        }
        assert!(normalize(b"<a>\xff</a>").is_none());
    }

    #[test]
    fn do_sau_co_gioi_han() {
        let nested = |depth: usize| format!("{}{}", "<a>".repeat(depth), "</a>".repeat(depth));
        assert!(read(&nested(MAX_DEPTH)).is_some());
        assert!(read(&nested(MAX_DEPTH + 1)).is_none());
        assert!(read(&nested(100_000)).is_none());
    }
}
