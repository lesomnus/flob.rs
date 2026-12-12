//! Just enough XML for S3's answers: ListObjectsV2's `ListBucketResult`, a
//! copy's result, a multipart upload's ID, an `<Error>`. Elements, their text
//! and the five predefined and numeric character references; attributes,
//! namespaces, comments, processing instructions and a doctype are skipped.

use std::fmt;

/// An element: its local name, its text (all of it, concatenated) and its
/// child elements.
#[derive(Debug, Default)]
pub(crate) struct Element {
    pub name: String,
    pub text: String,
    pub children: Vec<Element>,
}

impl Element {
    /// The first child named `name`.
    pub fn child(&self, name: &str) -> Option<&Element> {
        self.children.iter().find(|c| c.name == name)
    }

    /// Every child named `name`.
    pub fn all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Element> + 'a {
        self.children.iter().filter(move |c| c.name == name)
    }

    /// The text of the first child named `name`, or empty.
    pub fn text_of(&self, name: &str) -> &str {
        self.child(name).map_or("", |c| c.text.as_str())
    }
}

#[derive(Debug)]
pub(crate) struct XmlError(String);

impl fmt::Display for XmlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "xml: {}", self.0)
    }
}

impl std::error::Error for XmlError {}

fn err<T>(msg: impl Into<String>) -> Result<T, XmlError> {
    Err(XmlError(msg.into()))
}

/// Parses a document into its root element.
pub(crate) fn parse(input: &[u8]) -> Result<Element, XmlError> {
    let s = match core::str::from_utf8(input) {
        Ok(s) => s,
        Err(_) => return err("not UTF-8"),
    };
    let mut p = Parser { s, i: 0 };
    p.misc()?;
    if p.i >= s.len() {
        return err("no root element");
    }
    let root = p.element()?;
    p.misc()?;
    if p.i < s.len() {
        return err("content after the root element");
    }
    Ok(root)
}

struct Parser<'a> {
    s: &'a str,
    i: usize,
}

impl<'a> Parser<'a> {
    fn rest(&self) -> &'a str {
        &self.s[self.i..]
    }

    /// Skips white space, comments, processing instructions and a doctype.
    fn misc(&mut self) -> Result<(), XmlError> {
        loop {
            let rest = self.rest();
            let trimmed = rest.trim_start();
            self.i += rest.len() - trimmed.len();
            if !self.skip_markup()? {
                return Ok(());
            }
        }
    }

    /// Skips one `<?...?>`, `<!--...-->` or `<!...>` here, if there is one.
    fn skip_markup(&mut self) -> Result<bool, XmlError> {
        let rest = self.rest();
        let end = if rest.starts_with("<?") {
            rest.find("?>").map(|e| e + 2)
        } else if let Some(comment) = rest.strip_prefix("<!--") {
            comment.find("-->").map(|e| e + 7)
        } else if rest.starts_with("<!") && !rest.starts_with("<![CDATA[") {
            rest.find('>').map(|e| e + 1)
        } else {
            return Ok(false);
        };
        match end {
            Some(e) => {
                self.i += e;
                Ok(true)
            }
            None => err("unterminated markup"),
        }
    }

    fn element(&mut self) -> Result<Element, XmlError> {
        let rest = self.rest();
        if !rest.starts_with('<') {
            return err("expected an element");
        }
        let Some(close) = tag_end(rest) else {
            return err("unterminated tag");
        };
        let tag = &rest[1..close];
        self.i += close + 1;
        let (tag, empty) = match tag.strip_suffix('/') {
            Some(t) => (t, true),
            None => (tag, false),
        };
        let qname = tag
            .split(|c: char| c.is_ascii_whitespace())
            .next()
            .unwrap_or("");
        if qname.is_empty() {
            return err("an element without a name");
        }
        let mut el = Element {
            name: local(qname).to_owned(),
            ..Element::default()
        };
        if empty {
            return Ok(el);
        }
        loop {
            let rest = self.rest();
            if rest.is_empty() {
                return err(format!("unexpected end of document in <{qname}>"));
            }
            if let Some(after) = rest.strip_prefix("</") {
                let Some(e) = after.find('>') else {
                    return err("unterminated end tag");
                };
                if after[..e].trim_end() != qname {
                    return err(format!(
                        "element <{qname}> closed by </{}>",
                        after[..e].trim_end()
                    ));
                }
                self.i += 2 + e + 1;
                return Ok(el);
            }
            if let Some(after) = rest.strip_prefix("<![CDATA[") {
                let Some(e) = after.find("]]>") else {
                    return err("unterminated CDATA");
                };
                el.text.push_str(&after[..e]);
                self.i += 9 + e + 3;
                continue;
            }
            if self.skip_markup()? {
                continue;
            }
            if rest.starts_with('<') {
                el.children.push(self.element()?);
                continue;
            }
            let e = rest.find('<').unwrap_or(rest.len());
            unescape(&rest[..e], &mut el.text)?;
            self.i += e;
        }
    }
}

/// Where a start tag ends, past any quoted attribute values.
fn tag_end(s: &str) -> Option<usize> {
    let mut quote = None;
    for (i, c) in s.char_indices().skip(1) {
        match (quote, c) {
            (None, '"' | '\'') => quote = Some(c),
            (Some(q), c) if c == q => quote = None,
            (None, '>') => return Some(i),
            _ => {}
        }
    }
    None
}

fn local(qname: &str) -> &str {
    qname.rsplit_once(':').map_or(qname, |(_, l)| l)
}

fn unescape(s: &str, out: &mut String) -> Result<(), XmlError> {
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        let Some(e) = after.find(';') else {
            return err("unterminated entity");
        };
        let name = &after[..e];
        let c = match name {
            "lt" => '<',
            "gt" => '>',
            "amp" => '&',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let n = if let Some(h) = name.strip_prefix("#x") {
                    u32::from_str_radix(h, 16).ok()
                } else if let Some(d) = name.strip_prefix('#') {
                    d.parse().ok()
                } else {
                    None
                };
                match n.and_then(char::from_u32) {
                    Some(c) => c,
                    None => return err(format!("invalid entity &{name};")),
                }
            }
        };
        out.push(c);
        rest = &after[e + 1..];
    }
    out.push_str(rest);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listing() {
        let doc = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name>
<IsTruncated>true</IsTruncated><NextContinuationToken>a&amp;b&#x2F;&#61;</NextContinuationToken>
<Contents><Key>refs/a%2Fb</Key><Size>0</Size></Contents><Contents><Key>x</Key></Contents>
<CommonPrefixes><Prefix>refs/~/</Prefix></CommonPrefixes><Empty/><!-- c --></ListBucketResult>"#;
        let root = parse(doc).unwrap();
        assert_eq!(root.name, "ListBucketResult");
        assert_eq!(root.text_of("IsTruncated"), "true");
        assert_eq!(root.text_of("NextContinuationToken"), "a&b/=");
        let keys: Vec<_> = root.all("Contents").map(|c| c.text_of("Key")).collect();
        assert_eq!(keys, ["refs/a%2Fb", "x"]);
        assert_eq!(
            root.child("CommonPrefixes").unwrap().text_of("Prefix"),
            "refs/~/"
        );
        assert!(root.child("Empty").is_some());
    }

    #[test]
    fn broken() {
        for doc in [
            &b"<broken>"[..],
            b"",
            b"<a></b>",
            b"<a>&bogus;</a>",
            b"<a/><b/>",
        ] {
            assert!(parse(doc).is_err(), "{:?}", String::from_utf8_lossy(doc));
        }
    }
}
