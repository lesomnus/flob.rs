//! Cross-language vectors: `tests/go` prints what Go flob, at the commit its
//! `go.mod` pins, makes of digests, namespace IDs and segments, and label keys;
//! this asserts the port makes the same of each.
//!
//! It needs `go` on `PATH` (or `FLOB_GO`) and the module proxy. Without `go`
//! it is skipped, unless `FLOB_REQUIRE_GO` is set, as CI sets it.
#![cfg(not(target_arch = "wasm32"))]

use std::path::Path;
use std::process::Command;

use flob::{Algorithm, Digest, DigestError, NamespaceError};
use serde_json::Value;

/// The Go flob commit these vectors are of; `tests/go/go.mod` pins it.
const GO_FLOB_COMMIT: &str = "461385e34c39";

fn vectors() -> Option<Value> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/go");
    let go = std::env::var("FLOB_GO").unwrap_or_else(|_| "go".to_owned());
    let out = match Command::new(&go)
        .args(["run", "."])
        .current_dir(&dir)
        .output()
    {
        Err(e)
            if e.kind() == std::io::ErrorKind::NotFound
                && std::env::var_os("FLOB_REQUIRE_GO").is_none() =>
        {
            eprintln!("go_vectors: skipped, {go:?} not found");
            return None;
        }
        res => res.unwrap_or_else(|e| panic!("run {go:?}: {e}")),
    };
    assert!(
        out.status.success(),
        "go run: {}\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    Some(serde_json::from_slice(&out.stdout).expect("the vectors are JSON"))
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn str_of<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_else(|| panic!("{key} of {v}"))
}

#[test]
fn go_vectors() {
    let Some(v) = vectors() else { return };
    let flob = str_of(&v, "flob");
    assert!(
        flob.ends_with(GO_FLOB_COMMIT),
        "vectors of Go flob {flob}, not {GO_FLOB_COMMIT}"
    );
    eprintln!("go_vectors: {} with Go flob {flob}", str_of(&v, "go"));

    let digests = v["digests"].as_array().unwrap();
    for d in digests {
        let input = str_of(d, "input");
        let got = Digest::parse(input);
        match d.get("error").and_then(Value::as_str) {
            None => assert_eq!(
                got.as_ref().map(Digest::as_str),
                Ok(str_of(d, "digest")),
                "{input:?}"
            ),
            Some(kind) => {
                let want = match kind {
                    "format" => DigestError::InvalidFormat,
                    "length" => DigestError::InvalidLength,
                    "unsupported" => DigestError::Unsupported,
                    other => panic!("{input:?}: Go error {other}"),
                };
                assert_eq!(got, Err(want), "{input:?}");
            }
        }
    }

    let contents = v["contents"].as_array().unwrap();
    for c in contents {
        let data = unhex(str_of(c, "content_hex"));
        for algorithm in Algorithm::ALL {
            assert_eq!(
                algorithm.digest(&data).as_str(),
                str_of(&c["digests"], algorithm.as_str()),
                "{algorithm} of {} bytes",
                data.len()
            );
        }
    }

    let namespaces = v["namespaces"].as_array().unwrap();
    for n in namespaces {
        let id = String::from_utf8(unhex(str_of(n, "id_hex"))).expect("the IDs are UTF-8");
        let segment = str_of(n, "segment");
        assert_eq!(flob::namespace_segment(&id), segment, "segment of {id:?}");
        assert_eq!(
            str_of(n, "listed_hex"),
            str_of(n, "id_hex"),
            "Go lists {id:?} as itself"
        );
        assert_eq!(
            flob::namespace_id(segment).as_deref(),
            Ok(id.as_str()),
            "ID of {segment:?}"
        );
    }

    let segments = v["segments"].as_array().unwrap();
    let mut not_utf8 = 0;
    for s in segments {
        let segment = str_of(s, "segment");
        let got = flob::namespace_id(segment);
        match s["id_hex"].as_str() {
            None => assert!(got.is_err(), "Go skips {segment:?}; the port reads {got:?}"),
            Some(h) => match String::from_utf8(unhex(h)) {
                Ok(id) => assert_eq!(got, Ok(id), "{segment:?}"),
                // Go takes any bytes as an ID; the port takes str.
                Err(_) => {
                    assert_eq!(got, Err(NamespaceError::NotUtf8), "{segment:?}");
                    not_utf8 += 1;
                }
            },
        }
    }
    assert!(
        not_utf8 > 0,
        "the vectors hold a namespace that is not UTF-8"
    );

    let keys = v["label_keys"].as_array().unwrap();
    for k in keys {
        let key = str_of(k, "key");
        assert_eq!(
            flob::canonical_label_key(key),
            str_of(k, "canonical"),
            "{key:?}"
        );
    }

    eprintln!(
        "go_vectors: {} digests, {} contents, {} namespace IDs, {} segments, {} label keys agree",
        digests.len(),
        contents.len(),
        namespaces.len(),
        segments.len(),
        keys.len()
    );
}
