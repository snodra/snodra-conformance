//! The reference service against real hubs (`SNODRA_SERVER_IMAGE`, default `snodra-server:dev`
//! to change it) and the runner's fake hubs: the whole level on one hub, then the two-hub part of
//! L1-HUBS on two. Needs Docker.
//!
//! It asserts exactly the known failures of the pinned library, so a gap stays visible and a fix
//! (or a new failure) changes the test.

mod support;

use snodra_conformance::report::{Report, Status};

/// Checks the reference service fails at the pinned library, with the reason (none at
/// snodra-messaging 0.18.1).
const KNOWN_FAILURES: &[(&str, &str)] = &[];

fn expect(verdicts: &[snodra_conformance::report::Verdict]) -> Vec<String> {
    let mut wrong = Vec::new();
    for v in verdicts {
        let expected = if KNOWN_FAILURES.iter().any(|(id, _)| *id == v.id) {
            Status::Fail
        } else {
            Status::Pass
        };
        if v.status != expected {
            wrong.push(format!(
                "{} {:?} (expected {expected:?}): {}",
                v.id, v.status, v.detail
            ));
        }
    }
    wrong
}

/// L1-NOTICE runs on a fake hub only: no Docker.
#[tokio::test(flavor = "multi_thread")]
async fn rust_reference_passes_l1_notice() {
    let verdicts = support::run(&["L1-NOTICE"], &[], Vec::new()).await;
    let v = support::verdict(&verdicts, "L1-NOTICE");
    assert_eq!(v.status, Status::Pass, "{}", v.detail);
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_reference_passes_level_1() {
    support::reference_service();
    // One hub: every check (L1-HUBS on fake hubs only).
    let (h1, a) = support::hub_container().await;
    let verdicts = support::run(&[], &[], vec![a.clone()]).await;
    println!(
        "{}",
        Report::new("conformance-rust", 1, false, verdicts.clone()).text()
    );
    let mut wrong = expect(&verdicts);
    // The reference service leaves its hub with an empty Register: the check must have seen it.
    if !support::verdict(&verdicts, "L1-EMPTY-CONTRACTS")
        .detail
        .contains("Register(s) without types on SIGTERM")
    {
        wrong.push("L1-EMPTY-CONTRACTS saw no drain of the reference service".into());
    }
    // Two hubs: L1-HUBS with its part on two real hubs.
    let (_h2, b) = support::hub_container().await;
    let two = support::run(&["L1-HUBS"], &[], vec![a, b]).await;
    println!(
        "{}",
        Report::new("conformance-rust", 1, true, two.clone()).text()
    );
    if !support::verdict(&two, "L1-HUBS")
        .detail
        .contains("registered on both real hubs")
    {
        wrong.push("L1-HUBS did not run its two-hub part".into());
    }
    wrong.extend(expect(&two));
    drop(h1);
    assert!(wrong.is_empty(), "{wrong:#?}");
}
