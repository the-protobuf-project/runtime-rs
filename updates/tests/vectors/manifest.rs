//! manifest.vec, and what it does not say.

use std::collections::HashMap;
use std::io::Cursor;

use ring::signature::{ED25519, UnparsedPublicKey};
use updates::{Algorithm, Ed25519Key, Error, Manifest, Release, Signed, Version, digest};

use crate::vec::{Case, array, hex, read};

/// The fields of each body, the bytes written again, and each signature.
#[test]
fn manifest_vectors() {
    let mut keys = HashMap::new();
    let (mut fields, mut verifies, mut signatures) = (0, 0, 0);
    for c in read("manifest.vec") {
        let i = |k: &str| c.input[k].as_str();
        match c.kind.as_str() {
            "pubkey" => {
                keys.insert(i("id").to_string(), array::<32>(i("pub")));
            }
            "fields" => {
                fields += 1;
                check_fields(&c);
            }
            "verify" => {
                verifies += 1;
                let key = UnparsedPublicKey::new(&ED25519, hex(i("pub")));
                let ok = key.verify(&hex(i("msg")), &hex(i("sig"))).is_ok();
                assert_eq!(ok, c.answer == "OK", "{}", c.name);
            }
            "offer" => {
                let body = hex(i("body"));
                let m = Manifest::decode(&body);
                assert!(c.answer != "BAD_MANIFEST" || m.is_err(), "{}", c.name);
                let Ok(m) = m else { continue };
                if m.algorithm != Algorithm::ED25519 || i("sigcheck") == "-" {
                    continue;
                }
                signatures += 1;
                assert_eq!(m.encode()[..], body[..], "{}", c.name);
                let Ok(signature) = hex(i("sig")).try_into() else {
                    assert_ne!(i("sigcheck"), "OK", "{}", c.name); // a signature of another size
                    continue;
                };
                let s = Signed {
                    body: body.try_into().unwrap(),
                    key_id: 0,
                    signature,
                };
                let ok = s.verify(&keys[i("key_id")]).is_ok();
                assert_eq!(ok, i("sigcheck") == "OK", "{}", c.name);
            }
            _ => {}
        }
    }
    assert_eq!((fields, verifies), (5, 3));
    assert!(signatures >= 200, "{signatures} signatures ran");
}

fn check_fields(c: &Case) {
    let Ok(m) = Manifest::decode(&hex(&c.input["body"])) else {
        // One case is a body that is refused; every other field of it is in the other cases.
        assert_eq!(c.output["flags"].parse::<u32>().map(|f| f == 0), Ok(false));
        return;
    };
    let up = |b: &[u8]| b.iter().map(|x| format!("{x:02X}")).collect::<String>();
    for (k, v) in [
        ("sig_alg", m.algorithm.0.to_string()),
        ("target", m.target.to_string()),
        ("image_size", m.image_size.to_string()),
        ("image_digest", up(&m.image_digest)),
        ("version", m.version.to_string()),
        ("min_current_version", m.min_version.to_string()),
        ("security_version", m.security_version.to_string()),
        ("hw_mask", m.hardware.to_string()),
        ("product_id", up(&m.product)),
        ("audience", up(&m.audience)),
    ] {
        assert_eq!(v, c.output[k], "{}: {k}", c.name);
    }
}

#[test]
fn a_release_is_checked_before_it_is_sent() {
    let image = b"firmware".repeat(100);
    let (image_size, image_digest) = digest(Cursor::new(&image)).unwrap();
    let m = Manifest {
        image_size,
        image_digest,
        version: Version::new(1, 0, 0, 0),
        ..Manifest::default()
    };
    let key = Ed25519Key::from_seed(&[7; 32]).unwrap();
    let s = Signed::sign(&m, 7, &key).unwrap();
    s.verify(&key.public()).unwrap();
    assert!(matches!(s.verify(&[0; 32]), Err(Error::BadSignature)));
    Release::new(s.clone(), image.clone(), 800).unwrap();
    let mut other = image.clone();
    other[5] ^= 1;
    for (image, size) in [(other, 800), (image.clone(), 10)] {
        let r = Release::new(s.clone(), image, size);
        assert!(matches!(r, Err(Error::ImageMismatch(_))), "{r:?}");
    }
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("image.bin");
    std::fs::write(&path, &image).unwrap();
    assert_eq!(*Release::open(s.clone(), &path).unwrap().manifest(), m);

    let mut b = s.to_bytes();
    assert_eq!((b.len(), Signed::from_bytes(&b).unwrap()), (176, s));
    assert!(Signed::from_bytes(&b[1..]).is_err());
    b[24] ^= 1;
    let changed = Signed::from_bytes(&b).unwrap();
    assert!(changed.verify(&key.public()).is_err());
    let ecdsa = Manifest {
        algorithm: Algorithm::ECDSA_P256,
        ..m
    };
    let r = Signed::sign(&ecdsa, 7, &key);
    assert!(matches!(r, Err(Error::Algorithm)));
}

#[test]
fn versions_are_ordered_and_named() {
    let order = [
        "0.0.0.0",
        "1.2.3.4",
        "1.2.3.5",
        "1.2.4.0",
        "1.3.0.0",
        "128.0.32768.2147483648",
        "255.255.65535.4294967295",
    ];
    let versions: Vec<Version> = order.iter().map(|s| s.parse().unwrap()).collect();
    assert!(versions.is_sorted_by(|a, b| a < b));
    for (v, s) in versions.iter().zip(order) {
        assert_eq!(v.to_string(), s);
    }
    assert_eq!("1.2".parse::<Version>().unwrap(), Version::new(1, 2, 0, 0));
    for bad in ["", "1.2.3.4.5", "256", "1.-1", "+1", "a", "1."] {
        assert!(bad.parse::<Version>().is_err(), "{bad:?} is a version");
    }
}
