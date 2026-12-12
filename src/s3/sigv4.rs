//! AWS Signature Version 4 for S3, without the AWS SDK: Go flob's `sigv4.go`.
//!
//! Only what the store needs: the `Authorization` header over a body that is
//! empty, held whole (its SHA-256 known before the request is sent) or
//! streamed as `UNSIGNED-PAYLOAD` with the service checking
//! `x-amz-checksum-sha256` instead; and the query string of a presigned URL.
//!
//! Reference: <https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-authenticating-requests.html>

use core::fmt;
use core::future::Future;
use std::sync::Arc;
use std::time::Duration;

use sha2::Digest as _;

use super::time::{amz_date, date_stamp, rfc3339};
use crate::{BoxFuture, Error, Result, SystemTime};

/// The SHA-256 of an empty body: the payload hash of a request that carries
/// none (HEAD, GET, DELETE, a listing, an empty reference marker).
pub(crate) const EMPTY_PAYLOAD_HASH: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// The payload hash of a body that is not signed: a presigned URL's, and a
/// streamed blob's, which the service checks by `x-amz-checksum-sha256`.
pub(crate) const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

/// The longest a presigned URL may be valid: SigV4's bound on `X-Amz-Expires`.
pub(crate) const PRESIGN_MAX_EXPIRY: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Request headers left out of a signature, as Go's `headersNotSigned`: the
/// transport's, which flob does not control. Every other header a request
/// carries is signed.
const NOT_SIGNED: [&str; 6] = [
    "authorization",
    "content-length",
    "user-agent",
    "accept-encoding",
    "connection",
    "x-amzn-trace-id",
];

/// The error a [`CredentialsProvider`] fails with.
pub type CredentialsError = Box<dyn std::error::Error + Send + Sync>;

/// The access key requests are signed with (Go's `Credentials`).
///
/// A fixed set is itself a [`CredentialsProvider`] that always gives itself.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Credentials {
    /// The access key ID.
    pub access_key_id: String,
    /// The secret access key.
    pub secret_access_key: String,
    /// The session token of temporary (STS) credentials; empty for none.
    pub session_token: String,
    /// When these credentials stop working; `None` is never. A signature is
    /// refused once it has passed, and a presigned URL is cut short so that it
    /// does not outlive them.
    pub expires: Option<SystemTime>,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field(
                "session_token",
                &if self.session_token.is_empty() {
                    ""
                } else {
                    "<redacted>"
                },
            )
            .field("expires", &self.expires)
            .finish()
    }
}

/// Gives the credentials to sign with (Go's `CredentialsProvider`).
///
/// It is asked before every signature, presigned URLs included, from many
/// tasks at once, so it should be cheap; a provider that rotates keys gives a
/// whole set each time, which is used whole for that one signature. An error
/// fails the request before it is sent.
pub trait CredentialsProvider: Send + Sync {
    /// The credentials to sign the next request with.
    fn retrieve(&self) -> BoxFuture<'_, Result<Credentials, CredentialsError>>;
}

impl CredentialsProvider for Credentials {
    fn retrieve(&self) -> BoxFuture<'_, Result<Credentials, CredentialsError>> {
        Box::pin(async move { Ok(self.clone()) })
    }
}

/// A function as a [`CredentialsProvider`] (Go's `CredentialsFunc`): for a set
/// replaced while running, such as a mounted secret or a minted STS token.
pub struct CredentialsFn<F>(
    /// The function, asked before each signature.
    pub F,
);

impl<F, Fut> CredentialsProvider for CredentialsFn<F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<Credentials, CredentialsError>> + Send + 'static,
{
    fn retrieve(&self) -> BoxFuture<'_, Result<Credentials, CredentialsError>> {
        Box::pin((self.0)())
    }
}

/// The clock signatures are dated by, and a reclaim measures its grace
/// against.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// The failure of a [`CredentialsProvider`], or credentials that have expired.
#[derive(Debug)]
struct CredentialsFailure(Option<CredentialsError>, String);

impl fmt::Display for CredentialsFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(e) => write!(f, "s3: credentials: {e}"),
            None => write!(f, "s3: credentials: {}", self.1),
        }
    }
}

impl std::error::Error for CredentialsFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0
            .as_ref()
            .map(|e| &**e as &(dyn std::error::Error + 'static))
    }
}

/// Signs for one region (the service is always `s3`).
pub(crate) struct Signer {
    /// `None` signs with empty credentials, as Go's nil provider does.
    pub creds: Option<Arc<dyn CredentialsProvider>>,
    pub region: String,
    pub clock: Clock,
}

const SERVICE: &str = "s3";

impl Signer {
    pub fn now(&self) -> SystemTime {
        (self.clock)()
    }

    /// The credentials to sign with at `t` (Go's `signer.retrieve`).
    pub async fn retrieve(&self, t: SystemTime) -> Result<Credentials> {
        let Some(p) = &self.creds else {
            return Ok(Credentials::default());
        };
        let c = p
            .retrieve()
            .await
            .map_err(|e| Error::other(CredentialsFailure(Some(e), String::new())))?;
        if let Some(expires) = c.expires {
            if t >= expires {
                return Err(Error::other(CredentialsFailure(
                    None,
                    format!("expired at {}", rfc3339(expires)),
                )));
            }
        }
        Ok(c)
    }

    fn scope(&self, t: SystemTime) -> String {
        format!("{}/{}/{SERVICE}/aws4_request", date_stamp(t), self.region)
    }

    /// Signs a request in place (Go's `signer.sign`): sets `x-amz-date`,
    /// `x-amz-content-sha256` and, with a session token,
    /// `x-amz-security-token`, then appends `authorization`. Every header in
    /// `headers` but [`NOT_SIGNED`]'s is signed, with `host`. Names are
    /// lowercase. `canonical_uri` and `canonical_query` are what goes on the
    /// wire, already in their SigV4 encodings.
    #[allow(clippy::too_many_arguments)]
    pub fn sign(
        &self,
        creds: &Credentials,
        t: SystemTime,
        method: &str,
        canonical_uri: &str,
        canonical_query: &str,
        host: &str,
        headers: &mut Vec<(String, String)>,
        payload_hash: &str,
    ) {
        let date = amz_date(t);
        set(headers, "x-amz-date", &date);
        set(headers, "x-amz-content-sha256", payload_hash);
        if !creds.session_token.is_empty() {
            set(headers, "x-amz-security-token", &creds.session_token);
        }

        let mut signed: Vec<(&str, &str)> = vec![("host", host)];
        for (name, value) in headers.iter() {
            if !NOT_SIGNED.contains(&name.as_str()) {
                signed.push((name, value));
            }
        }
        signed.sort_by(|a, b| a.0.cmp(b.0));
        let (canonical_headers, signed_headers) = canonical_headers(&signed);

        let canonical_request = [
            method,
            if canonical_uri.is_empty() {
                "/"
            } else {
                canonical_uri
            },
            canonical_query,
            &canonical_headers,
            &signed_headers,
            payload_hash,
        ]
        .join("\n");
        let scope = self.scope(t);
        let signature = self.signature(creds, t, &scope, &canonical_request);
        headers.push((
            "authorization".to_owned(),
            format!(
                "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
                creds.access_key_id
            ),
        ));
    }

    /// The query string of a presigned URL, `X-Amz-Signature` last (Go's
    /// `signer.presignQueryHeaders`). `host` is always signed; `headers`, keyed
    /// by their names in any case, are signed too, so the URL is good only for
    /// a request that carries each with exactly its value. `expires` is first
    /// cut to what is left of the credentials' lifetime, then held to
    /// [1 s, 7 days], in whole seconds.
    #[allow(clippy::too_many_arguments)]
    pub fn presign_query(
        &self,
        creds: &Credentials,
        t: SystemTime,
        method: &str,
        canonical_uri: &str,
        host: &str,
        headers: &[(String, String)],
        mut expires: Duration,
    ) -> Result<String> {
        let date = amz_date(t);
        let scope = self.scope(t);
        if let Some(until) = creds.expires {
            expires = expires.min(until.duration_since(t).unwrap_or_default());
        }
        expires = expires.clamp(Duration::from_secs(1), PRESIGN_MAX_EXPIRY);

        let mut names: Vec<(String, &str)> = vec![("host".to_owned(), host)];
        for (name, value) in headers {
            let name = name.to_ascii_lowercase();
            if name == "host" {
                return Err(Error::other("s3: presign: host is signed already"));
            }
            names.push((name, value));
        }
        names.sort_by(|a, b| a.0.cmp(&b.0));
        let signed: Vec<(&str, &str)> = names.iter().map(|(n, v)| (n.as_str(), *v)).collect();
        let (canonical_headers, signed_headers) = canonical_headers(&signed);

        let mut q = vec![
            ("X-Amz-Algorithm".to_owned(), "AWS4-HMAC-SHA256".to_owned()),
            (
                "X-Amz-Credential".to_owned(),
                format!("{}/{scope}", creds.access_key_id),
            ),
            ("X-Amz-Date".to_owned(), date),
            ("X-Amz-Expires".to_owned(), expires.as_secs().to_string()),
            ("X-Amz-SignedHeaders".to_owned(), signed_headers.clone()),
        ];
        if !creds.session_token.is_empty() {
            q.push((
                "X-Amz-Security-Token".to_owned(),
                creds.session_token.clone(),
            ));
        }
        let query = canonical_query(&q);
        let canonical_request = [
            method,
            canonical_uri,
            &query,
            &canonical_headers,
            &signed_headers,
            UNSIGNED_PAYLOAD,
        ]
        .join("\n");
        let signature = self.signature(creds, t, &scope, &canonical_request);
        Ok(format!("{query}&X-Amz-Signature={signature}"))
    }

    fn signature(
        &self,
        creds: &Credentials,
        t: SystemTime,
        scope: &str,
        canonical_request: &str,
    ) -> String {
        let string_to_sign = [
            "AWS4-HMAC-SHA256",
            &amz_date(t),
            scope,
            &hex(&sha256(canonical_request.as_bytes())),
        ]
        .join("\n");
        hex(&hmac_sha256(
            &signing_key(&creds.secret_access_key, &date_stamp(t), &self.region),
            string_to_sign.as_bytes(),
        ))
    }
}

/// Replaces or adds a header.
pub(crate) fn set(headers: &mut Vec<(String, String)>, name: &str, value: &str) {
    match headers.iter_mut().find(|(n, _)| n == name) {
        Some(h) => h.1 = value.to_owned(),
        None => headers.push((name.to_owned(), value.to_owned())),
    }
}

/// The canonical headers block and the signed-headers list, from headers
/// sorted by their lowercase names.
fn canonical_headers(sorted: &[(&str, &str)]) -> (String, String) {
    let mut block = String::new();
    let mut names = Vec::with_capacity(sorted.len());
    for (name, value) in sorted {
        block.push_str(name);
        block.push(':');
        block.push_str(&canonical_header_value(value));
        block.push('\n');
        names.push(*name);
    }
    (block, names.join(";"))
}

/// A header value as SigV4 signs it, as Go's `strings.Fields` does it:
/// surrounding white space trimmed, inner runs of it one space. White space is
/// Unicode's, as Go's (so U+00A0 counts, as it does in Go and MinIO).
pub(crate) fn canonical_header_value(v: &str) -> String {
    v.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The signing key of a secret for a day and region.
pub(crate) fn signing_key(secret: &str, date_stamp: &str, region: &str) -> [u8; 32] {
    let k = hmac_sha256(format!("AWS4{secret}").as_bytes(), date_stamp.as_bytes());
    let k = hmac_sha256(&k, region.as_bytes());
    let k = hmac_sha256(&k, SERVICE.as_bytes());
    hmac_sha256(&k, b"aws4_request")
}

/// HMAC-SHA256 (RFC 2104).
pub(crate) fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&sha256(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = sha2::Sha256::new();
    inner.update(k.map(|b| b ^ 0x36));
    inner.update(data);
    let mut outer = sha2::Sha256::new();
    outer.update(k.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

pub(crate) fn sha256(data: &[u8]) -> [u8; 32] {
    sha2::Sha256::digest(data).into()
}

pub(crate) fn hex(b: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &b in b {
        s.push(HEX[usize::from(b >> 4)] as char);
        s.push(HEX[usize::from(b & 0xf)] as char);
    }
    s
}

/// `s` in SigV4's URI encoding (Go's `awsURIEncode`): `A-Z a-z 0-9 - _ . ~`
/// as they are, every other byte `%XX` in uppercase hex, and `/` kept unless
/// `encode_slash`.
pub(crate) fn uri_encode(s: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        match c {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(c as char)
            }
            b'/' if !encode_slash => out.push('/'),
            _ => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push('%');
                out.push(HEX[usize::from(c >> 4)] as char);
                out.push(HEX[usize::from(c & 0xf)] as char);
            }
        }
    }
    out
}

/// Query parameters as SigV4's canonical query string (Go's `canonicalQuery`):
/// names and values encoded, sorted by name and then value, `&`-joined.
pub(crate) fn canonical_query(q: &[(String, String)]) -> String {
    let mut pairs: Vec<(String, String)> = q
        .iter()
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Standard base64 with padding (Go's `base64.StdEncoding`).
pub(crate) fn base64(b: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut s = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = (u32::from(c[0]) << 16)
            | (u32::from(*c.get(1).unwrap_or(&0)) << 8)
            | u32::from(*c.get(2).unwrap_or(&0));
        s.push(A[(n >> 18) as usize & 63] as char);
        s.push(A[(n >> 12) as usize & 63] as char);
        s.push(if c.len() > 1 {
            A[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        s.push(if c.len() > 2 {
            A[n as usize & 63] as char
        } else {
            '='
        });
    }
    s
}

#[cfg(test)]
mod tests {
    //! Go's `sigv4_test.go`: AWS's own published examples for S3, which pin
    //! the signer to the reference algorithm.
    use super::*;
    use std::time::UNIX_EPOCH;

    const ACCESS: &str = "AKIAIOSFODNN7EXAMPLE";
    const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

    fn may_24_2013() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_369_353_600)
    }

    fn example() -> (Signer, Credentials) {
        let t = may_24_2013();
        (
            Signer {
                creds: None,
                region: "us-east-1".to_owned(),
                clock: Arc::new(move || t),
            },
            Credentials {
                access_key_id: ACCESS.to_owned(),
                secret_access_key: SECRET.to_owned(),
                ..Credentials::default()
            },
        )
    }

    fn signature_of(headers: &[(String, String)]) -> String {
        let auth = &headers
            .iter()
            .find(|(n, _)| n == "authorization")
            .unwrap()
            .1;
        auth.rsplit_once("Signature=").unwrap().1.to_owned()
    }

    #[test]
    fn get_object_example() {
        let (s, c) = example();
        let mut h = vec![("range".to_owned(), "bytes=0-9".to_owned())];
        s.sign(
            &c,
            s.now(),
            "GET",
            "/test.txt",
            "",
            "examplebucket.s3.amazonaws.com",
            &mut h,
            EMPTY_PAYLOAD_HASH,
        );
        assert_eq!(
            signature_of(&h),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        assert!(h.contains(&("x-amz-date".to_owned(), "20130524T000000Z".to_owned())));
    }

    #[test]
    fn put_object_example() {
        let (s, c) = example();
        let mut h = vec![
            (
                "date".to_owned(),
                "Fri, 24 May 2013 00:00:00 GMT".to_owned(),
            ),
            (
                "x-amz-storage-class".to_owned(),
                "REDUCED_REDUNDANCY".to_owned(),
            ),
        ];
        s.sign(
            &c,
            s.now(),
            "PUT",
            "/test%24file.text",
            "",
            "examplebucket.s3.amazonaws.com",
            &mut h,
            "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072",
        );
        assert_eq!(
            signature_of(&h),
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
        );
    }

    #[test]
    fn presign_get_object_example() {
        let (s, c) = example();
        let q = s
            .presign_query(
                &c,
                s.now(),
                "GET",
                "/test.txt",
                "examplebucket.s3.amazonaws.com",
                &[],
                Duration::from_secs(86400),
            )
            .unwrap();
        assert!(
            q.ends_with(
                "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
            ),
            "{q}"
        );
        assert!(q.contains(
            "X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
        ));
    }

    #[test]
    fn presign_clamps_expiry() {
        let (s, c) = example();
        for (ttl, want) in [
            (Duration::ZERO, "X-Amz-Expires=1&"),
            (Duration::from_millis(1500), "X-Amz-Expires=1&"),
            (Duration::from_secs(30 * 24 * 3600), "X-Amz-Expires=604800&"),
        ] {
            let q = s
                .presign_query(&c, s.now(), "GET", "/k", "h", &[], ttl)
                .unwrap();
            assert!(q.contains(want), "{ttl:?}: {q}");
        }
    }

    #[test]
    fn presign_is_cut_to_the_credentials() {
        let (s, mut c) = example();
        c.expires = Some(s.now() + Duration::from_secs(120));
        let q = s
            .presign_query(&c, s.now(), "GET", "/k", "h", &[], Duration::from_secs(900))
            .unwrap();
        assert!(q.contains("X-Amz-Expires=120&"), "{q}");
    }

    #[test]
    fn session_token_is_signed() {
        let (s, mut c) = example();
        c.session_token = "token".to_owned();
        let mut h = Vec::new();
        s.sign(
            &c,
            s.now(),
            "GET",
            "/k",
            "",
            "h",
            &mut h,
            EMPTY_PAYLOAD_HASH,
        );
        let auth = &h.iter().find(|(n, _)| n == "authorization").unwrap().1;
        assert!(
            auth.contains(
                "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token,"
            ),
            "{auth}"
        );
        let q = s
            .presign_query(&c, s.now(), "GET", "/k", "h", &[], Duration::from_secs(60))
            .unwrap();
        assert!(q.contains("X-Amz-Security-Token=token"), "{q}");
    }

    #[test]
    fn presign_refuses_host_among_headers() {
        let (s, c) = example();
        let h = [("Host".to_owned(), "x".to_owned())];
        assert!(
            s.presign_query(&c, s.now(), "PUT", "/k", "h", &h, Duration::from_secs(1))
                .is_err()
        );
    }

    #[test]
    fn expired_credentials_are_refused() {
        let (mut s, mut c) = example();
        c.expires = Some(s.now());
        s.creds = Some(Arc::new(c));
        let e = futures_executor::block_on(s.retrieve(s.now())).unwrap_err();
        assert!(
            e.to_string().contains("expired at 2013-05-24T00:00:00Z"),
            "{e}"
        );
    }

    #[test]
    fn uri_encoding() {
        // Go's TestAwsURIEncode.
        for (input, slash, want) in [
            ("abc-_.~XYZ019", false, "abc-_.~XYZ019"),
            ("a b", false, "a%20b"),
            ("a/b", false, "a/b"),
            ("a/b", true, "a%2Fb"),
            ("a+b=c&d", true, "a%2Bb%3Dc%26d"),
            ("한", false, "%ED%95%9C"),
            ("$", false, "%24"),
        ] {
            assert_eq!(uri_encode(input, slash), want, "{input:?}");
        }
    }

    #[test]
    fn header_values_fold_as_go_fields() {
        assert_eq!(canonical_header_value("  a \t b\u{a0}c  "), "a b c");
        assert_eq!(canonical_header_value("\u{0b}x\u{85}y\u{3000}"), "x y");
    }

    #[test]
    fn base64_and_hmac() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        // RFC 4231, test case 2.
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // RFC 4231, test case 6: a key longer than the block.
        assert_eq!(
            hex(&hmac_sha256(
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First"
            )),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }
}
