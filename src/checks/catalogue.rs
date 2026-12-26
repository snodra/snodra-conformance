//! Message contracts: what a `Register` declares (`Register.contracts`), the versions on requests,
//! the empty `Register` of a drain, the refusal of a contract, and what a hub with its schema
//! catalogue on shows of it all (the rules of
//! <https://snodra.damoreira.com/docs/library-authors/contracts/>), and the hub's notices about them.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tonic::Code;

use std::sync::Arc;

use super::connection::{echo_until_ready, instance_of};
use super::{CheckResult, OrFail, Problem, Run, SutRef, ensure, ms, requests_of, scripted, up};
use crate::catalogue::{self, Live};
use crate::fake_hub::{FakeHub, Session};
use crate::peer::{self, Peer, Registration};
use crate::proto::{ContractKind, NoticeKind, Register, Request, RequestMode};
use crate::wire;

const SCHEMA_VERSION: &str = "snodra-schema-version";
const RESPONSE_VERSION: &str = "snodra-response-schema-version";
const VERSIONED: &str = "conformance.Versioned";

/// The types a `Register` lists as commands or queries (shared ones included), once each.
fn listed(r: &Register) -> BTreeSet<&str> {
    r.command_types
        .iter()
        .chain(&r.query_types)
        .chain(&r.shared_query_types)
        .map(String::as_str)
        .collect()
}

use crate::contracts::shared_schemas as catalogue_files;

/// The start of a document, for a message.
fn shorten(text: &str) -> String {
    let mut out: String = text.chars().take(160).collect();
    if out.len() < text.len() {
        out.push('…');
    }
    out
}

fn kind_name(kind: i32) -> &'static str {
    match ContractKind::try_from(kind) {
        Ok(ContractKind::Command) => "a command",
        Ok(ContractKind::Query) => "a query",
        _ => "no kind",
    }
}

/// The first `Register` of the instance's stream.
fn first_register(s: &crate::fake_hub::Session) -> Result<Register, Problem> {
    s.registers()
        .into_iter()
        .next()
        .map(|(_, r)| r)
        .or_fail("the stream carries no Register")
}

fn version(v: u32) -> u32 {
    v.max(1)
}

/// The first `Register` of an instance on a fake hub, without waiting for an ack: a library whose
/// contracts the hub refuses must fail on the contracts, not on a missing ack. The instance and
/// the hub live as long as the returned guard.
async fn declared_by_the_service(run: &Run) -> Result<(Register, Guard), Problem> {
    let fake = FakeHub::start("fake-hub-1").await;
    scripted(&fake);
    let sut = run.launch(&run.spec(vec![fake.address()]))?;
    let session = run.registered(&sut, &fake, 0).await?;
    let reg = first_register(&session)?;
    Ok((
        reg,
        Guard {
            _sut: sut,
            _session: session,
            _fake: fake,
        },
    ))
}

struct Guard {
    _sut: SutRef,
    _session: Arc<Session>,
    _fake: FakeHub,
}

pub async fn contracts(run: Run) -> CheckResult {
    let (reg, _rig) = declared_by_the_service(&run).await?;
    let types = listed(&reg);
    ensure!(
        !types.is_empty(),
        "the Register lists no command or query type"
    );
    let mut wrong: Vec<String> = Vec::new();
    let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
    let (mut largest, mut documents, mut shared_checked) = (0usize, 0usize, 0usize);
    for c in &reg.contracts {
        *seen.entry(c.r#type.as_str()).or_default() += 1;
        let name = &c.r#type;
        if !types.contains(name.as_str()) {
            wrong.push(format!(
                "a contract for {name}, which the Register does not list as a command or query type"
            ));
            continue;
        }
        let listed_as = |list: &[String]| list.iter().any(|t| t == name);
        let kind = if listed_as(&reg.command_types) {
            ContractKind::Command
        } else {
            ContractKind::Query
        };
        if c.kind != kind as i32 {
            wrong.push(format!(
                "{name} is listed as {} but its contract says {}",
                kind_name(kind as i32),
                kind_name(c.kind)
            ));
        }
        if c.shared != listed_as(&reg.shared_query_types) {
            wrong.push(format!(
                "{name}: the contract's shared flag is {}, the type {} in Register.shared_query_types",
                c.shared,
                if c.shared { "is not" } else { "is" }
            ));
        }
        if c.subscription != listed_as(&reg.subscription_query_types) {
            wrong.push(format!(
                "{name}: the contract's subscription flag is {}, the type {} in Register.subscription_query_types",
                c.subscription,
                if c.subscription { "is not" } else { "is" }
            ));
        }
        if let Some(files) = catalogue_files(name) {
            shared_checked += 1;
            if !c.schema_override {
                wrong.push(format!(
                    "{name}: schema_override is false, but the conformance types declare the shared schemas of contract/overrides/ as overrides"
                ));
            }
            for (what, declared, file, text) in [
                (
                    "payload",
                    &c.payload_schema,
                    &files.payload_file,
                    files.payload,
                ),
                (
                    "response",
                    &c.response_schema,
                    &files.response_file,
                    files.response,
                ),
            ] {
                // Results, not `.ok()`: two documents that do not parse are not equal.
                let want = catalogue::canonical_json(text.as_bytes());
                if want.is_err() || catalogue::canonical_json(declared) != want {
                    wrong.push(format!(
                        "{name}: the {what} schema differs from the shared schema contract/overrides/{file} (every conformance service declares these exact documents; declared: {})",
                        shorten(&String::from_utf8_lossy(declared))
                    ));
                }
            }
        }
        for (what, schema) in [
            ("payload", &c.payload_schema),
            ("response", &c.response_schema),
        ] {
            documents += 1;
            largest = largest.max(schema.len());
            if let Err(e) = catalogue::canonical_json(schema) {
                wrong.push(format!(
                    "{name}: the {what} schema ({} bytes) is refused: {e}",
                    schema.len()
                ));
            }
        }
    }
    for (t, n) in &seen {
        if *n > 1 {
            wrong.push(format!(
                "{n} contracts for {t}: a type has exactly one contract"
            ));
        }
    }
    let missing: Vec<&&str> = types.iter().filter(|t| !seen.contains_key(**t)).collect();
    if !missing.is_empty() {
        wrong.push(format!(
            "no contract for {} of the {} listed types: {missing:?}",
            missing.len(),
            types.len()
        ));
    }
    if !reg.event_contracts.is_empty() {
        wrong.push(format!(
            "{} event contracts, but the service has no event handler",
            reg.event_contracts.len()
        ));
    }
    ensure!(
        wrong.is_empty(),
        "the Register's contracts break the rules of the schema catalogue (a hub with its catalogue on refuses it): {}",
        wrong.join("; ")
    );
    if let Err(e) = catalogue::validate(&reg, true, &Live::default()) {
        return Err(Problem::Fail(format!(
            "a hub with its catalogue on would refuse the Register with {:?}: {}",
            e.code, e.message
        )));
    }
    Ok(format!(
        "one contract for each of the {} listed types, its kind and its shared and subscription flags agreeing with the lists; {documents} schemas, each a JSON object within 64 KiB and 100 levels (the largest {largest} bytes); the {shared_checked} conformance types declare the shared schemas of contract/overrides/ as overrides; no event contract",
        types.len()
    ))
}

pub async fn contract_versions(run: Run) -> CheckResult {
    let (reg, _rig) = declared_by_the_service(&run).await?;
    ensure!(
        reg.command_types.iter().any(|t| t == VERSIONED),
        "{VERSIONED} is not in Register.command_types (the service must serve it: contract/{VERSIONED}.json)"
    );
    let c = reg
        .contracts
        .iter()
        .find(|c| c.r#type == VERSIONED)
        .or_fail(&format!("no contract for {VERSIONED}"))?;
    ensure!(
        c.payload_version == 2 && c.response_version == 3,
        "{VERSIONED} is declared at payload version {}, response version {} (expected payload 2, response 3: the request type is at version 2, its reply type at version 3)",
        c.payload_version,
        c.response_version
    );
    let others: Vec<String> = reg
        .contracts
        .iter()
        .filter(|c| {
            c.r#type != VERSIONED
                && (version(c.payload_version), version(c.response_version)) != (1, 1)
        })
        .map(|c| {
            format!(
                "{} (payload {}, response {})",
                c.r#type, c.payload_version, c.response_version
            )
        })
        .collect();
    ensure!(
        others.is_empty(),
        "every other type of the service is at version 1 (payload 1, response 1), but these are declared otherwise: {others:?}"
    );
    Ok(format!(
        "{VERSIONED} declared at payload 2, response 3; the other {} types at (1, 1)",
        reg.contracts.len() - 1
    ))
}

/// The versions a request must carry: the target's.
fn expected(r: &Request) -> (&'static str, &'static str) {
    if r.r#type == VERSIONED {
        ("2", "3")
    } else {
        ("1", "1")
    }
}

pub async fn version_headers(run: Run) -> CheckResult {
    let rig = run.on_fake(|_| {}).await?;
    let s = &rig.session;
    // Every mode, started and not waited for (the fake hub answers only unary requests): the
    // request is what is looked at.
    for (op, target) in [
        ("unary", "probe"),
        ("unary", "probe-query"),
        ("scatter", "probe-query"),
        ("stream", "probe-stream"),
        ("subscribe", "probe-watch"),
    ] {
        let sent = s
            .command(
                "conformance.Send",
                json!({ "op": op, "target": target, "payload": {}, "timeoutMs": 4000, "async": true }),
            )
            .await
            .or_fail(&format!("conformance.Send {op} {target}"))?;
        ensure!(
            sent["opId"].is_string(),
            "conformance.Send {op} {target} (async) answered {sent} (expected an opId)"
        );
    }
    // A nested request, sent from inside a handler.
    s.command(
        "conformance.Relay",
        json!({ "target": "probe", "payload": { "relay": true } }),
    )
    .await
    .or_fail("conformance.Relay")?;
    // A type at versions other than 1, sent to the service's own type: through the hub, the
    // request is seen here; answered in-process, the handler saw the headers (conformance.Versioned
    // answers them).
    let versioned = s
        .command(
            "conformance.Send",
            json!({ "op": "unary", "target": "versioned", "payload": {}, "timeoutMs": 4000 }),
        )
        .await;
    let versioned = super::outcome(versioned, "a send to conformance.Versioned")?;
    let all = |s: &crate::fake_hub::Session| -> Vec<Request> {
        s.select(|m| match &m.message {
            Some(crate::proto::client_message::Message::Request(r)) => Some(r.clone()),
            _ => None,
        })
        .into_iter()
        .map(|(_, r)| r)
        .collect()
    };
    let sent = s
        .until(Duration::from_secs(10), || {
            let r = all(s);
            let modes: BTreeSet<i32> = r.iter().map(|r| r.mode).collect();
            (modes.len() >= 4).then_some(r)
        })
        .await
        .or_fail("the library did not send a unary, a scatter-gather, a streaming and a subscription request within 10 s")?;
    let mut wrong = Vec::new();
    for r in &sent {
        let (schema, response) = expected(r);
        let got = |h: &str| r.headers.get(h).map(String::as_str);
        if got(SCHEMA_VERSION) != Some(schema) || got(RESPONSE_VERSION) != Some(response) {
            wrong.push(format!(
                "{} {} request {}: {SCHEMA_VERSION} {:?}, {RESPONSE_VERSION} {:?} (expected {schema:?} and {response:?})",
                r.r#type,
                wire::mode_name(r.mode),
                r.id,
                got(SCHEMA_VERSION),
                got(RESPONSE_VERSION)
            ));
        }
    }
    ensure!(
        wrong.is_empty(),
        "requests of the service without both version headers, or with another version than the target's: {}",
        wrong.join("; ")
    );
    let types: BTreeSet<&str> = sent.iter().map(|r| r.r#type.as_str()).collect();
    for t in ["conformance.runner.Probe", "conformance.runner.ProbeQuery"] {
        ensure!(
            types.contains(t),
            "no {t} request reached the hub (saw {types:?}): the headers of a command and of a query are both looked at"
        );
    }
    ensure!(
        sent.iter()
            .any(|r| r.r#type == "conformance.runner.Probe"
                && wire::json(&r.payload)["relay"] == true),
        "the request a handler sent while it handled conformance.Relay (a nested request, payload {{\"relay\": true}}) never reached the hub: nested requests carry the version headers too"
    );
    let modes: BTreeSet<String> = sent.iter().map(|r| wire::mode_name(r.mode)).collect();
    let via_hub = requests_of(s, VERSIONED);
    if via_hub.is_empty() {
        // Answered in-process: the handler's own view of the request.
        let seen = &versioned["payload"]["headers"];
        ensure!(
            versioned["result"] == "ok"
                && seen[SCHEMA_VERSION] == "2"
                && seen[RESPONSE_VERSION] == "3",
            "a send to {VERSIONED} never reached the hub and its handler saw the headers {seen} (expected {SCHEMA_VERSION} 2 and {RESPONSE_VERSION} 3 on the in-process path too): {versioned}"
        );
    }
    // The headers are the library's: a caller cannot set them (any letter case), and nothing is
    // sent for the refused call.
    let before = all(s).len();
    let mut refused = Vec::new();
    for name in [
        SCHEMA_VERSION,
        "Snodra-Schema-Version",
        "SNODRA-RESPONSE-SCHEMA-VERSION",
        "Snodra-Response-Schema-Version",
    ] {
        let v = super::outcome(
            s.command(
                "conformance.Send",
                json!({ "op": "unary", "target": "probe", "payload": {}, "headers": { name: "9" } }),
            )
            .await,
            &format!("a send with the header {name}"),
        )?;
        ensure!(
            v["result"] == "error" && v["error"]["kind"] == "refused",
            "a caller-set {name:?} header came back as {v} (expected refused before sending: the two version headers are the library's)"
        );
        refused.push(name);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    ensure!(
        all(s).len() == before,
        "a request went out for a call that set a reserved version header"
    );
    Ok(format!(
        "{} requests in modes {modes:?} (and one nested in a handler) carried {SCHEMA_VERSION} and {RESPONSE_VERSION}, explicit also for version 1 and 2 / 3 for {VERSIONED} ({}); a caller-set {refused:?} is refused before sending",
        sent.len(),
        if via_hub.is_empty() {
            "seen by its handler, answered in-process"
        } else {
            "seen at the hub"
        }
    ))
}

pub async fn empty_contracts(run: Run) -> CheckResult {
    // Acknowledged first: a drain leaves a registration that stands.
    let rig = run.on_fake(|_| {}).await?;
    let s = Arc::clone(&rig.session);
    let first = first_register(&s)?;
    // Up and serving, not only acknowledged: a library that is still starting has not yet got
    // anything to drain.
    up(&rig.sut, "conformance.View was not answered", async {
        for _ in 0..20 {
            if let Ok(v) = s.query("conformance.View", json!({})).await
                && v["hubIds"].as_array().is_some_and(|h| !h.is_empty())
            {
                return Some(());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        None
    })
    .await?;
    ensure!(
        !first.contracts.is_empty(),
        "the first Register declares no contract (L1-CONTRACTS): there is nothing for an empty Register to leave out"
    );
    // The graceful stop (SIGTERM): the library leaves the hub with a Register that lists no type.
    let stopped = rig.sut.stop(Duration::from_secs(5)).await;
    ensure!(stopped, "the service did not stop within 5 s of SIGTERM");
    // What the library wrote before it left is read by the fake hub a moment later.
    s.closed(Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let registers = s.registers();
    let empty: Vec<(usize, &Register)> = registers
        .iter()
        .enumerate()
        .filter(|(i, (_, r))| *i > 0 && listed(r).is_empty())
        .map(|(i, (_, r))| (i, r))
        .collect();
    let wrong: Vec<String> = empty
        .iter()
        .filter(|(_, r)| !r.contracts.is_empty() || !r.event_contracts.is_empty())
        .map(|(i, r)| {
            format!(
                "Register {i} lists no type but declares {} contracts and {} event contracts: {:?}",
                r.contracts.len(),
                r.event_contracts.len(),
                r.contracts
                    .iter()
                    .map(|c| c.r#type.as_str())
                    .collect::<Vec<_>>()
            )
        })
        .collect();
    ensure!(
        wrong.is_empty(),
        "an empty Register (a drain) carries no contracts and no event contracts; a hub with its catalogue on refuses a contract for a type the Register does not list: {}",
        wrong.join("; ")
    );
    Ok(if empty.is_empty() {
        "the service wrote no Register without types before it stopped, so there was no drain to check (an empty Register on shutdown is a should); the revival of a drained hub address with the full set of contracts is not observable from outside, and stays with the library's own tests".to_string()
    } else {
        format!(
            "{} Register(s) without types on SIGTERM, none with a contract or an event contract; the full set is declared again by each reconnect (L1-RECONNECT: identical Register)",
            empty.len()
        )
    })
}

pub async fn contract_refused(run: Run) -> CheckResult {
    let fake = crate::fake_hub::FakeHub::start("fake-hub-1").await;
    let message = "conformance refusal: orders.PlaceOrder (payload 1, response 1) already has a live definition with a different schema; a changed schema needs a new version";
    fake.refuse_next(
        (0..3)
            .map(|_| (Code::FailedPrecondition, message.to_string()))
            .collect(),
    );
    let sut = run.launch(&run.spec(vec![fake.address()]))?;
    let s3 = up(
        &sut,
        "the service did not register again after three FAILED_PRECONDITION refusals",
        fake.registered(3, run.startup() + Duration::from_secs(40)),
    )
    .await?;
    ensure!(sut.is_running(), "the service stopped after the refusals");
    let starts: Vec<Instant> = fake.sessions().iter().map(|s| s.started).collect();
    let gaps: Vec<u64> = starts.windows(2).map(|w| ms(w[1] - w[0])).collect();
    // contracts.md, Refusals: at most one Register to that hub within a second (100 ms of
    // tolerance), and no further than the backoff cap (5 s, 1 s of tolerance) for the next one.
    ensure!(
        gaps[..3].iter().all(|g| (900..=6000).contains(g)),
        "after a FAILED_PRECONDITION refusal of a Register the next one came after {gaps:?} ms (expected at least 1 s: at most one Register to a hub within a second, and at most the 5 s cap)"
    );
    for window in starts.windows(2) {
        ensure!(
            ms(window[1] - window[0]) >= 900,
            "two Registers within {} ms of each other after a FAILED_PRECONDITION refusal",
            ms(window[1] - window[0])
        );
    }
    s3.until(Duration::from_secs(5), || s3.acked().then_some(()))
        .await
        .or_fail("the Register after the refusals was not acknowledged")?;
    let v = s3
        .query("conformance.View", json!({}))
        .await
        .or_fail("conformance.View")?;
    let last = v["lastRejection"].as_str().unwrap_or_default();
    ensure!(
        last.contains("conformance refusal"),
        "the service exposes {:?} as its last rejection (expected the hub's message: a FAILED_PRECONDITION on a Register is a refusal like INVALID_ARGUMENT)",
        v["lastRejection"]
    );
    Ok(format!(
        "three Registers refused with FAILED_PRECONDITION: the service kept running, retried after {gaps:?} ms (never two within a second, no tight loop), exposed the hub's message as the reason"
    ))
}

pub async fn catalogue(run: Run) -> CheckResult {
    // What the service declares, read off a fake hub first: the live catalogue is compared to it.
    let declared = {
        let (reg, rig) = declared_by_the_service(&run).await?;
        drop(rig);
        reg
    };
    let hub = run.hub();
    let sender = Peer::connect(
        &hub,
        Registration {
            service: "conformance-runner-catalogue".into(),
            ..Registration::default()
        },
        |_, _| {},
    )
    .await
    .map_err(Problem::Fail)?;
    let spec = run.spec(vec![hub.clone()]);
    let sut = run.launch(&spec)?;
    up(&sut, "the service did not answer through the hub", async {
        echo_until_ready(&sender, run.startup()).await.ok()
    })
    .await?;
    let entries = match peer::catalogue(&hub).await {
        Ok(entries) => entries,
        Err(status) if status.code() == Code::Unimplemented => {
            return Err(Problem::Skip(format!(
                "the hub at {hub} has no Catalog service (a hub before 0.7): {}",
                status.message()
            )));
        }
        Err(status) => return Err(Problem::Fail(format!("Catalog.List on {hub}: {status}"))),
    };
    if entries.is_empty() {
        return Err(Problem::Skip(format!(
            "the hub at {hub} lists no contract at all, so its schema catalogue is off (SNODRA_SERVER_CATALOG=off): there is nothing to compare"
        )));
    }
    let service = &run.options().service;
    let me = instance_of(&hub, &spec.instance).await?;
    let handled: BTreeSet<&str> = me
        .command_types
        .iter()
        .chain(&me.query_types)
        .chain(&me.shared_query_types)
        .map(String::as_str)
        .collect();
    ensure!(
        !handled.is_empty(),
        "the hub lists no type for instance {}",
        spec.instance
    );
    let topology = peer::topology(&hub).await.map_err(Problem::Fail)?;
    let mine: Vec<&crate::proto::CatalogEntry> = entries
        .iter()
        .filter(|e| e.instances.contains(&spec.instance))
        .collect();
    let mut wrong = Vec::new();
    for t in &handled {
        let Some(e) = mine.iter().find(|e| e.r#type == *t) else {
            wrong.push(format!(
                "{t} is handled by the instance but absent from Catalog.List"
            ));
            continue;
        };
        if !e.services.contains(service) {
            wrong.push(format!(
                "{t} (payload {}, response {}) is served by {:?}, not by {service}",
                e.payload_version, e.response_version, e.services
            ));
        }
        let kind = if me.command_types.iter().any(|c| c == t) {
            ContractKind::Command
        } else {
            ContractKind::Query
        };
        match declared.contracts.iter().find(|c| c.r#type == *t) {
            Some(c) => {
                let (declared_at, live_at) = (
                    (version(c.payload_version), version(c.response_version)),
                    (version(e.payload_version), version(e.response_version)),
                );
                if declared_at != live_at {
                    wrong.push(format!(
                        "{t} is declared at (payload {}, response {}) and live at (payload {}, response {})",
                        declared_at.0, declared_at.1, live_at.0, live_at.1
                    ));
                }
            }
            None => wrong.push(format!(
                "{t} is handled but has no contract in the Register"
            )),
        }
        let shared_live = topology
            .types
            .iter()
            .find(|o| o.r#type == *t)
            .is_some_and(|o| o.shared);
        let shared_declared = declared.shared_query_types.iter().any(|d| d == t);
        if shared_live != shared_declared {
            wrong.push(format!(
                "{t} is {} in the Register and {} in the hub's topology",
                if shared_declared {
                    "shared"
                } else {
                    "exclusive"
                },
                if shared_live { "shared" } else { "exclusive" }
            ));
        }
        if e.kind != kind as i32 {
            wrong.push(format!(
                "{t} is {} in the catalogue, {} in the instance's lists",
                kind_name(e.kind),
                kind_name(kind as i32)
            ));
        }
        for (what, schema) in [
            ("payload", &e.payload_schema),
            ("response", &e.response_schema),
        ] {
            if serde_json::from_slice::<Value>(schema).is_ok_and(|v| v.is_object()) {
                continue;
            }
            wrong.push(format!(
                "{t}: the catalogue shows no {what} schema (a JSON object) for it"
            ));
        }
    }
    for e in &mine {
        if !handled.contains(e.r#type.as_str()) {
            wrong.push(format!(
                "the catalogue lists {} for the instance, which does not handle it",
                e.r#type
            ));
        }
    }
    if let Some(e) = mine.iter().find(|e| e.r#type == VERSIONED) {
        if (e.payload_version, e.response_version) != (2, 3) {
            wrong.push(format!(
                "{VERSIONED} is live at (payload {}, response {}), expected (payload 2, response 3)",
                e.payload_version, e.response_version
            ));
        }
    } else {
        wrong.push(format!("{VERSIONED} is not in the catalogue"));
    }
    ensure!(
        wrong.is_empty(),
        "Catalog.List does not show the service's contracts as it declared them: {}",
        wrong.join("; ")
    );
    // The subscription flag is not in the catalogue; the hub shows it by refusing the wrong mode.
    let mut checked = 0;
    for t in &handled {
        let subscription = declared.subscription_query_types.iter().any(|d| d == t);
        if me.command_types.iter().any(|c| c == t) {
            continue;
        }
        let (mode, label) = if subscription {
            (RequestMode::Unary, "a unary request to a subscription type")
        } else {
            (
                RequestMode::Subscription,
                "a subscription to a type that is not one",
            )
        };
        let answer = sender
            .request(
                wire::request_mode(&wire::new_id(), t, &json!({}), mode, 0),
                Duration::from_secs(5),
            )
            .await;
        let refused = answer.error.as_ref().map(|e| e.code)
            == Some(crate::proto::ErrorCode::InvalidRequest as i32);
        if !refused {
            wrong.push(format!(
                "{t}: {label} was not refused with INVALID_REQUEST, so the hub's flag for it differs from the Register's (subscription: {subscription})"
            ));
        }
        checked += 1;
    }
    ensure!(
        wrong.is_empty(),
        "the hub's view of the subscription flags differs from the Register: {}",
        wrong.join("; ")
    );
    // The hub routes by the two headers to the exact contract: a request that names (2, 3) reaches
    // the service only if the service declared those versions and sends them itself.
    let out = super::outcome(
        sender
            .command(
                "conformance.Send",
                json!({ "op": "unary", "target": "versioned", "payload": {}, "timeoutMs": 5000 }),
            )
            .await,
        "a send to conformance.Versioned",
    )?;
    ensure!(
        out["result"] == "ok",
        "a send of {VERSIONED} through the hub, which routes by (payload 2, response 3), failed: {out}"
    );
    Ok(format!(
        "Catalog.List shows all {} types of instance {} under service {service}, with kind, versions, shared flag and a payload and a response schema each, as the Register declared them; the hub's subscription flag agrees for {checked} query types; {VERSIONED} live at (payload 2, response 3) and reached through the hub by its version headers",
        handled.len(),
        spec.instance
    ))
}

/// One notice the fake hub sends in `L1-NOTICE`: the raw kind, the contract, and the kind the
/// service must report for it.
struct SentNotice {
    kind: i32,
    expected: &'static str,
    type_name: &'static str,
    payload_version: u32,
    response_version: u32,
    event: bool,
    message: &'static str,
}

/// 2027-01-31T00:00:00Z: the retirement date of the deprecated contract.
const RETIRE_AT_MS: i64 = 1_801_353_600_000;

/// What the fake hub sends: a deprecated notice, the same again (the library logs it once but
/// passes on every one), an incompatible event contract, and a kind this hub.proto does not define.
fn notices_sent() -> Vec<SentNotice> {
    let deprecated = || SentNotice {
        kind: NoticeKind::Deprecated as i32,
        expected: "deprecated",
        type_name: "conformance.Echo",
        payload_version: 1,
        response_version: 1,
        event: false,
        message: "conformance: conformance.Echo (1, 1) is deprecated; send conformance.EchoQuery",
    };
    vec![
        deprecated(),
        deprecated(),
        SentNotice {
            kind: NoticeKind::Incompatible as i32,
            expected: "incompatible",
            type_name: "conformance.runner.Changed",
            payload_version: 2,
            response_version: 0,
            event: true,
            message: "conformance: event conformance.runner.Changed v2 breaks the backward compatibility policy of its type",
        },
        SentNotice {
            kind: 99,
            expected: "unknown",
            type_name: "conformance.EchoQuery",
            payload_version: 1,
            response_version: 1,
            event: false,
            message: "conformance: a kind of notice a later hub may send",
        },
    ]
}

/// How long the service has to list the notices in `conformance.View`.
const NOTICES_WITHIN: Duration = Duration::from_secs(5);

pub async fn notice(run: Run) -> CheckResult {
    let rig = run.on_fake(|_| {}).await?;
    let s = Arc::clone(&rig.session);
    // Up and serving: conformance.View answered, and its `notices` is required.
    let before = up(&rig.sut, "conformance.View was not answered", async {
        for _ in 0..20 {
            if let Ok(v) = s.query("conformance.View", json!({})).await
                && v["hubIds"].as_array().is_some_and(|h| !h.is_empty())
            {
                return Some(v);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        None
    })
    .await?;
    let Some(listed) = before["notices"].as_array() else {
        return Err(Problem::Fail(format!(
            "conformance.View has no notices array (the contract requires it: the hub notices the instance received, oldest first): {before}"
        )));
    };
    ensure!(
        listed.is_empty(),
        "conformance.View lists {} notices before the hub sent any: {before}",
        listed.len()
    );
    let sent = notices_sent();
    for n in &sent {
        let delivered = s.notice(
            n.kind,
            crate::proto::Notice {
                kind: 0,
                r#type: n.type_name.into(),
                payload_version: n.payload_version,
                response_version: n.response_version,
                event: n.event,
                message: n.message.into(),
                retire_at_ms: if n.expected == "deprecated" {
                    RETIRE_AT_MS
                } else {
                    0
                },
            },
        );
        ensure!(delivered, "the stream closed before the notices were sent");
    }
    // Every query is bounded by what is left of the window, so the check never waits past it.
    let started = Instant::now();
    let mut last: Option<Value> = None;
    let mut seen: Vec<Value> = Vec::new();
    loop {
        let left = NOTICES_WITHIN.saturating_sub(started.elapsed());
        if left.is_zero() {
            break;
        }
        if let Ok(Ok(v)) = tokio::time::timeout(left, s.query("conformance.View", json!({}))).await
        {
            seen = v["notices"].as_array().cloned().unwrap_or_default();
            let done = !v["notices"].is_array() || seen.len() >= sent.len();
            last = Some(v);
            if done {
                break;
            }
        }
        let left = NOTICES_WITHIN.saturating_sub(started.elapsed());
        tokio::time::sleep(left.min(Duration::from_millis(200))).await;
    }
    let Some(last) = last else {
        return Err(Problem::Fail(format!(
            "conformance.View was not answered within {} ms after the hub sent {} notices (a notice is informational: the instance keeps serving)",
            ms(NOTICES_WITHIN),
            sent.len()
        )));
    };
    ensure!(
        last["notices"].is_array(),
        "conformance.View has no notices array after the hub sent {} notices: {last}",
        sent.len()
    );
    ensure!(
        seen.len() == sent.len(),
        "conformance.View lists {} notices {} ms after the hub sent {} (a deprecated one, the same again, an incompatible event contract, a kind 99): {}",
        seen.len(),
        ms(started.elapsed()),
        sent.len(),
        Value::Array(seen.clone())
    );
    let mut wrong = Vec::new();
    for (i, (got, want)) in seen.iter().zip(&sent).enumerate() {
        let expected = json!({
            "kind": want.expected,
            "type": want.type_name,
            "payloadVersion": want.payload_version,
            "responseVersion": want.response_version,
            "event": want.event,
            "message": want.message,
        });
        let fields = [
            "kind",
            "type",
            "payloadVersion",
            "responseVersion",
            "event",
            "message",
        ];
        if fields.iter().any(|f| got[*f] != expected[*f]) {
            wrong.push(format!("notice {}: {got} (expected {expected})", i + 1));
        }
    }
    ensure!(
        wrong.is_empty(),
        "conformance.View lists the notices otherwise than the hub sent them (a kind the library does not know is \"unknown\"; oldest first): {}",
        wrong.join("; ")
    );
    let echoed = s
        .command("conformance.Echo", json!({ "after": "notices" }))
        .await
        .or_fail("a conformance.Echo sent after the notices was not answered")?;
    ensure!(
        echoed["payload"] == json!({ "after": "notices" }),
        "conformance.Echo after the notices answered {echoed}"
    );
    ensure!(
        !s.is_closed() && rig.fake.sessions().len() == 1,
        "the notices cost the stream: it is {}, and the fake hub saw {} streams (a notice is informational: the instance keeps its stream)",
        if s.is_closed() { "closed" } else { "open" },
        rig.fake.sessions().len()
    );
    Ok(format!(
        "{} notices (deprecated with a retirement date, the same again, incompatible for an event contract, kind 99) listed by conformance.View within {} ms as deprecated, deprecated, incompatible, unknown with their contracts and messages; a conformance.Echo after them answered on the same stream",
        sent.len(),
        ms(started.elapsed())
    ))
}
