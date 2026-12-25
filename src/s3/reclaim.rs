//! The S3 reclaim: Go's `S3Stores.Reclaim`, which puts a blob nothing
//! references aside before it removes it.
//!
//! An add that finds a blob in the bucket skips its upload, then writes its
//! reference. A sweep that listed the references before that and deleted the
//! blob after would leave a reference with no bytes, and nothing S3 offers
//! deletes an object only if nothing references it. So a sweep never deletes
//! what it has just found unreferenced: it copies `blob/` to `trash/` and
//! removes `blob/`, and a read of a reference whose `blob/` is gone finds the
//! bytes in `trash/`. A later sweep, once `trash/` has been there for the
//! grace, deletes it if nothing references the digest by then and puts it back
//! if something does. A blob is put aside only once it has itself been in the
//! bucket for the grace, so one a slow add uploaded is left to it.
//!
//! An upload in `up/` is the bytes of no blob until it is taken, and no
//! reference reads it, so one older than the grace is deleted outright.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use reqwest::{Method, StatusCode};

use super::client::{Body, Request, fail, fail_with, read_limited, status_error};
use super::list::Lister;
use super::sigv4::{EMPTY_PAYLOAD_HASH, hex, sha256, uri_encode};
use super::{Inner, parse_ref_key, parse_upload_key, xml};
use crate::io::next;
use crate::{Digest, Error, ReclaimError, Result, SystemTime};

pub(super) async fn reclaim(g: Arc<Inner>, grace: Duration) -> Result<usize, ReclaimError> {
    if grace.is_zero() {
        return Err(Error::NoGrace.into());
    }
    let before = g
        .signer
        .now()
        .checked_sub(grace)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    // A key the listing gives no time for is old, as Go's zero time is.
    let old = |t: Option<SystemTime>| t.is_none_or(|t| t < before);

    // Every reference, of every store, in one listing.
    let mut refs = HashSet::new();
    let mut list = Lister::new(g.clone(), format!("{}refs/", g.prefix), "");
    while let Some(entry) = next(&mut list).await {
        if let Some((d, _)) = parse_ref_key(&g, &entry?.key) {
            refs.insert(d);
        }
    }

    // What an earlier sweep put aside: gone for good, or back.
    let mut n = 0;
    let at = |n: usize| move |error: Error| ReclaimError { removed: n, error };
    let mut list = Lister::new(g.clone(), format!("{}trash/", g.prefix), "");
    while let Some(entry) = next(&mut list).await {
        let entry = entry.map_err(at(n))?;
        let Some(d) = parse_key(&g, &entry.key, "trash/") else {
            continue;
        };
        if !old(entry.modified) {
            continue;
        }
        if refs.contains(&d) {
            if !g.exists(&g.blob_key(&d)).await.map_err(at(n))? {
                copy(&g, &g.blob_key(&d), &entry.key, entry.size)
                    .await
                    .map_err(at(n))?;
            }
            g.delete(&entry.key, None).await.map_err(at(n))?;
            continue;
        }
        g.delete(&entry.key, None).await.map_err(at(n))?;
        n += 1;
    }

    // What nothing references now: aside.
    let mut list = Lister::new(g.clone(), format!("{}blob/", g.prefix), "");
    while let Some(entry) = next(&mut list).await {
        let entry = entry.map_err(at(n))?;
        let Some(d) = parse_key(&g, &entry.key, "blob/") else {
            continue;
        };
        if refs.contains(&d) || !old(entry.modified) {
            continue;
        }
        copy(&g, &g.trash_key(&d), &entry.key, entry.size)
            .await
            .map_err(at(n))?;
        g.delete(&entry.key, None).await.map_err(at(n))?;
    }

    // Uploads no take took: deleted, and not counted.
    let mut list = Lister::new(g.clone(), format!("{}up/", g.prefix), "");
    while let Some(entry) = next(&mut list).await {
        let entry = entry.map_err(at(n))?;
        if parse_upload_key(&g, &entry.key).is_some() && old(entry.modified) {
            g.delete(&entry.key, None).await.map_err(at(n))?;
        }
    }
    Ok(n)
}

/// The digest of a `blob/` or `trash/` key, if it is one exactly (Go's
/// `parseKey`).
fn parse_key(g: &Inner, key: &str, under: &str) -> Option<Digest> {
    let rest = key.strip_prefix(&format!("{}{under}", g.prefix))?;
    let (algo, hex) = rest.split_once('/')?;
    Digest::parse(&format!("{algo}:{hex}")).ok()
}

/// Copies `src` to `dst` inside the bucket, on the service's side: one
/// CopyObject, or UploadPartCopy in parts for an object larger than one
/// CopyObject takes (Go's `copyObject`).
async fn copy(g: &Inner, dst: &str, src: &str, size: u64) -> Result<()> {
    if size > g.copy_limit {
        return copy_parts(g, dst, src, size).await;
    }
    let req = Request::new(Method::PUT, dst)
        .header("x-amz-copy-source", source(g, src))
        .body(Body::Bytes(Vec::new()), EMPTY_PAYLOAD_HASH);
    let res = g.send(req).await?;
    if !res.status().is_success() {
        return Err(status_error("copy", res).await);
    }
    // A copy can fail after the service has answered 200; what it says then is
    // in the body.
    copy_result(&read_limited(res, 1 << 20).await?)
}

fn source(g: &Inner, src: &str) -> String {
    uri_encode(&format!("/{}/{src}", g.bucket), false)
}

async fn copy_parts(g: &Inner, dst: &str, src: &str, size: u64) -> Result<()> {
    let res = g
        .send(Request::new(Method::POST, dst).query("uploads", ""))
        .await?;
    if !res.status().is_success() {
        return Err(status_error("create copy multipart", res).await);
    }
    let body = read_limited(res, 1 << 20).await?;
    let doc = xml::parse(&body).map_err(|e| fail_with("create copy multipart", e))?;
    let upload = doc.text_of("UploadId").to_owned();
    if upload.is_empty() {
        return Err(fail("copy multipart: no upload id"));
    }
    match copy_parts_of(g, dst, src, size, &upload).await {
        Ok(()) => Ok(()),
        Err(e) => {
            let abort = Request::new(Method::DELETE, dst).query("uploadId", upload.clone());
            let _ = g.send(abort).await;
            Err(e)
        }
    }
}

async fn copy_parts_of(g: &Inner, dst: &str, src: &str, size: u64, upload: &str) -> Result<()> {
    let mut complete = String::from("<CompleteMultipartUpload>");
    let mut offset = 0;
    let mut part = 1;
    while offset < size {
        let end = (offset + g.copy_part).min(size) - 1;
        let req = Request::new(Method::PUT, dst)
            .query("partNumber", part.to_string())
            .query("uploadId", upload)
            .header("x-amz-copy-source", source(g, src))
            .header("x-amz-copy-source-range", format!("bytes={offset}-{end}"))
            .body(Body::Bytes(Vec::new()), EMPTY_PAYLOAD_HASH);
        let res = g.send(req).await?;
        if !res.status().is_success() {
            return Err(status_error("copy part", res).await);
        }
        let body = read_limited(res, 1 << 20).await?;
        let doc = xml::parse(&body).map_err(|e| fail_with("copy part", e))?;
        if doc.name != "CopyPartResult" {
            return Err(fail(format!(
                "copy part: expected element type <CopyPartResult> but have <{}>",
                doc.name
            )));
        }
        complete.push_str(&format!(
            "<Part><PartNumber>{part}</PartNumber><ETag>{}</ETag></Part>",
            escape(doc.text_of("ETag"))
        ));
        offset = end + 1;
        part += 1;
    }
    complete.push_str("</CompleteMultipartUpload>");
    let body = complete.into_bytes();
    let hash = hex(&sha256(&body));
    let req = Request::new(Method::POST, dst)
        .query("uploadId", upload)
        .body(Body::Bytes(body), hash);
    let res = g.send(req).await?;
    if !res.status().is_success() {
        return Err(status_error("complete copy multipart", res).await);
    }
    copy_result(&read_limited(res, 1 << 20).await?)
}

/// Copies the upload at `src`, `size` bytes long, to `blob/` at `dst`, with no
/// metadata but its content type, so that what the client added unsigned (a
/// `Content-Encoding`, a `Cache-Control`) does not reach other stores (Go's
/// `copyUpload`). An upload that is gone is [`Error::NotExist`], and a blob
/// already there is done.
pub(super) async fn copy_upload(g: &Inner, dst: &str, src: &str, size: u64) -> Result<()> {
    if size > g.copy_limit {
        // Not reached from presign_upload, which is one PUT; a multipart
        // upload is created with no metadata to replace.
        return copy_parts(g, dst, src, size).await;
    }
    let req = Request::new(Method::PUT, dst)
        .header("x-amz-copy-source", source(g, src))
        .header("x-amz-metadata-directive", "REPLACE")
        .header("content-type", "application/octet-stream")
        .header("if-none-match", "*")
        .body(Body::Bytes(Vec::new()), EMPTY_PAYLOAD_HASH);
    let res = g.send(req).await?;
    match res.status() {
        StatusCode::PRECONDITION_FAILED => Ok(()),
        StatusCode::NOT_FOUND => Err(Error::NotExist),
        s if !s.is_success() => Err(status_error("copy upload", res).await),
        _ => copy_result(&read_limited(res, 1 << 20).await?),
    }
}

/// The error a body the service answered 200 for may hold anyway (Go's
/// `copyResult`).
fn copy_result(b: &[u8]) -> Result<()> {
    if !b.windows(7).any(|w| w == b"<Error>") {
        return Ok(());
    }
    match xml::parse(b) {
        Ok(doc) => Err(fail(format!(
            "copy: {}: {}",
            doc.text_of("Code"),
            doc.text_of("Message")
        ))),
        Err(_) => Err(fail(format!("copy: {}", String::from_utf8_lossy(b).trim()))),
    }
}

/// Text as XML character data, as Go's `xml.Marshal` escapes it.
fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            c => out.push(c),
        }
    }
    out
}
