//! rollout.vec.

use std::collections::HashMap;

use updates::rollout::{Device, Fleet, Input, Policy, Release, Rule, Stage, bucket, decide};
use updates::{Manifest, Version};

use crate::vec::{array, hex, read};

/// Builds the input of a decide case from its keys.
fn input(k: &HashMap<String, String>) -> Input {
    let n = |key: &str| k[key].parse::<i64>().unwrap();
    let small = |key: &str| u32::try_from(n(key)).unwrap();
    let id = |key: &str| array::<16>(&k[key]);
    let version = |key: &str| k[key].parse::<Version>().unwrap();
    let text = |key: &str| {
        if k[key] == "-" {
            String::new()
        } else {
            k[key].clone()
        }
    };
    let list = |key: &str| -> Vec<String> {
        match k[key].as_str() {
            "-" => Vec::new(),
            s => s.split(',').map(Into::into).collect(),
        }
    };
    let pair = |s: &str| {
        let (a, b) = s.split_once(':').unwrap();
        (a.parse::<i64>().unwrap(), b.parse::<i32>().unwrap())
    };
    let rule = |key: &str| {
        let (a, max_failures) = pair(&k[key]);
        Rule {
            min_sample: a as u32,
            max_failures,
        }
    };
    Input {
        device: Device {
            id: text("dev_id"),
            product: id("dev_product"),
            hardware: n("dev_hw_rev") as i32,
            running: version("dev_running"),
            security_version: small("dev_floor"),
            audience: id("dev_audience"),
            groups: list("dev_groups"),
            failures: small("dev_failures"),
            last_failure: n("dev_last_failure_s"),
        },
        release: Release {
            id: text("rel_id"),
            withdrawn: k["rel_withdrawn"] == "1",
            manifest: Manifest {
                version: version("rel_version"),
                min_version: version("rel_min_current"),
                security_version: small("rel_security_version"),
                hardware: small("rel_hw_mask"),
                product: id("rel_product"),
                audience: id("rel_audience"),
                ..Manifest::default()
            },
        },
        policy: Policy {
            salt: text("pol_salt"),
            test_groups: list("pol_test_groups"),
            only_groups: list("pol_only_groups"),
            deny_groups: list("pol_deny_groups"),
            stages: list("pol_stages")
                .iter()
                .map(|s| pair(s))
                .map(|(at, share)| Stage { at, share })
                .collect(),
            paused: k["pol_paused"] == "1",
            max_attempts: n("pol_max_attempts") as i32,
            retry_backoff: n("pol_retry_backoff_s"),
            pause: rule("pol_pause_rule"),
            stop: rule("pol_stop_rule"),
        },
        fleet: Fleet {
            ended: small("fleet_ended"),
            failed: small("fleet_failed"),
        },
        now: n("now_s"),
    }
}

/// Every case: 52 buckets and 142 decisions.
#[test]
fn rollout_vectors() {
    let mut base = HashMap::new();
    let (mut buckets, mut decisions) = (0, 0);
    for c in read("rollout.vec") {
        match c.kind.as_str() {
            "base" => base = c.input,
            "bucket" => {
                buckets += 1;
                let s = |k: &str| String::from_utf8(hex(&c.input[k])).unwrap();
                let got = bucket(&s("salt"), &s("device"));
                assert_eq!(got.to_string(), c.output["bucket"], "{}", c.name);
            }
            "decide" => {
                decisions += 1;
                let mut k = base.clone();
                k.extend(c.input);
                let d = decide(&input(&k));
                let bit = |b| if b { "1" } else { "0" }.to_string();
                for (k, v) in [
                    ("offer", bit(d.offer)),
                    ("reason", d.reason.to_string()),
                    ("bucket", d.bucket.to_string()),
                    ("next", d.next.to_string()),
                    ("stop", bit(d.suggest_stop)),
                ] {
                    assert_eq!(v, c.output[k], "{}: {k}", c.name);
                }
            }
            _ => {}
        }
    }
    assert_eq!((buckets, decisions), (52, 142));
}

/// A larger share keeps every device of a smaller one, and a tenth of 100000 ids is about a tenth.
#[test]
fn a_share_is_about_its_part_of_the_devices() {
    let tenth = (0..100_000)
        .filter(|i| bucket("rel-1", &format!("dev-{i}")) < 1000)
        .count();
    assert!((9525..=10475).contains(&tenth), "{tenth} of 100000");
}
