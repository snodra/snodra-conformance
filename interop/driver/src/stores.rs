//! The `stores` subcommand: proves the shared brokers and stores across languages.
//!
//! One `store-interop` instance per language and store family is registered on the hub; the
//! driver addresses an instance with a routing key and reads what its consumer delivered. The
//! scenarios are:
//!
//! 1. one Kafka consumer group (family `kafka`) shared by the languages, each reading the other's
//!    events exactly once;
//! 2. one RabbitMQ Streams consumer name with single-active-consumer (family `rabbitmq`), the same;
//! 3. the outbox over PostgreSQL, MySQL and MongoDB: a language appends, both relay and consume,
//!    and each language reads the other's events;
//! 4. a processed-event marker written by one language skips the duplicate delivered to the other
//!    on each of those three stores.
//!
//! `--stores-level 4` (the default) runs all of them and then the hub's control plane and the
//! cross-language sagas over Go, Python and TypeScript. `--stores-level 2` runs scenarios 1 to 4 over the
//! languages that claim level 2 (`go,python,typescript`): the level-3 control scenarios and the
//! level-4 saga scenarios are skipped, because a level-2 library has no processor control, no dead
//! letters and no sagas. `--stores-level 3` runs scenarios 1 to 4 over the same three languages and
//! then the thirteen control scenarios with TypeScript in the cross-language pairs: a level-3
//! library has processor control and dead letters but no sagas, so only the five level-4 saga
//! scenarios are skipped. Every family gets one partition per language, so each language owns one
//! and consumes what the others publish.
//!
//! Names carry the run token: the sources are `snodra.interop.<run>.<family>` and the shared
//! databases are `snodra_interop_<run>`. The harness's compose file creates them; `run.sh`
//! removes everything it started.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use clap::Args as ClapArgs;
use serde::Deserialize;
use serde_json::json;

use snodra_conformance::peer::{Peer, Registration, topology};

use crate::Res;
use crate::call;
use crate::command;
use crate::hub::Api;

/// The service every probe registers.
const SERVICE: &str = "store-interop";
/// The store families, in scenario order.
const FAMILIES: [&str; 5] = ["kafka", "rabbitmq", "postgres", "mysql", "mongo"];
/// The families whose message store both languages share.
const SHARED: [&str; 3] = ["postgres", "mysql", "mongo"];
/// The languages the level-4 profile runs: the ones whose probes carry the level-3 control and the
/// level-4 saga commands.
const LEVEL4_LANGUAGES: [&str; 3] = ["go", "python", "typescript"];
/// The languages the level-2 subset supports: one probe per language, one partition each.
const LEVEL2_LANGUAGES: [&str; 3] = ["go", "python", "typescript"];
/// The languages the level-3 subset supports: the level-2 ones, which all carry the control
/// commands, but not the sagas.
const LEVEL3_LANGUAGES: [&str; 3] = ["go", "python", "typescript"];
/// The event type the probes publish.
const EVENT_TYPE: &str = "orders.OrderPlaced";
/// The level-3 control scenarios after the eight level-2 ones: status, hub pause, a pause each
/// language persists and the other obeys, two resets, four dead-letter retries (both cross
/// directions and each language alone), retry-all and discard, the event-store dead-letter mode,
/// and a reset the hub refuses for the missing capability.
const L3_SCENARIOS: usize = 13;
/// The level-4 control scenarios: level 3's, with every Go/Python pairing kept and TypeScript
/// added to them: status, hub pause, four cross pauses, the reset coverage (one per language),
/// seven dead-letter retries, retry-all and discard, the event-store dead-letter mode and the
/// refused reset. With the saga ones, a level-4 run is 5 + 3 + 19 + 12 = 39 scenarios (measured).
const L4_CONTROL_SCENARIOS: usize = 19;
/// The cross-language saga scenarios after the control ones: four continuations, three dispatch
/// leases, three deadlines and two local command-failure notices.
const SAGA_SCENARIOS: usize = 12;
/// The most resets the level-4 coverage runs before it fails: each of go, python and TypeScript
/// must execute at least one. The hub executes a reset on the instance with the freshest status
/// report, so the coverage sends each reset at a moment independent of the reports (every instance
/// reports PAUSED, then a uniformly random 0-5 s delay, see `RESET_DELAY_MAX`), and each language
/// then executes in proportion to its reporting rate. Measured over 75 such resets in one run (25
/// on each of postgres, mysql and mongo, three trains at go 5 s, python 4 s, TypeScript 3 s): go
/// 19 (0.253), python 29 (0.387), TypeScript 27 (0.360). The trains' phases are fixed per run when
/// the probes start, and they move each language's share: over 4 000 simulated phase sets, Go's
/// share has a 5th percentile of 0.16 (minimum 0.11). The chance that some language executes none
/// in B resets is at most the sum of (1 - p)^B over the languages, dominated by Go: at p = 0.16,
/// 0.0152 at B = 24 and 0.00094 at B = 40, under 0.1 % per run (0.0095 at the 0.11 minimum). Each
/// reset took 11.9-20.2 s (median 15.9 s), so the worst case is about 13.5 minutes; the loop stops
/// as soon as every language has executed one, typically within a few resets.
const LEVEL4_RESET_BOUND: usize = 40;
/// The families the level-4 reset coverage rotates over: the shared stores, where every language
/// has an instance the hub can pick (RabbitMQ declares no replay, and Kafka's markers live in
/// each instance's memory).
const LEVEL4_RESET_FAMILIES: [&str; 3] = ["postgres", "mysql", "mongo"];
/// The longest random delay before a level-4 reset: one full period of the slowest status train
/// (go's 5 s), so the request lands at a moment independent of every train's phase.
const RESET_DELAY_MAX: Duration = Duration::from_secs(5);

/// A delay drawn uniformly from 0 to `max`, at millisecond resolution.
fn random_delay(max: Duration) -> Duration {
    let span = max.as_millis().max(1) + 1;
    Duration::from_millis((uuid::Uuid::new_v4().as_u128() % span) as u64)
}

/// The languages a run of `level` proves, in the order the summary names them.
fn languages_for(level: u8) -> &'static [&'static str] {
    match level {
        2 => &LEVEL2_LANGUAGES,
        3 => &LEVEL3_LANGUAGES,
        _ => &LEVEL4_LANGUAGES,
    }
}

#[derive(ClapArgs)]
pub struct StoresArgs {
    /// The hub's address (host:port)
    #[arg(long)]
    hub: String,
    /// The hub's dashboard API (host:port); the harness passes the HTTP port it published
    #[arg(long)]
    hub_api: String,
    /// The languages that must be registered, comma-separated (`go,python,typescript`)
    #[arg(long, value_delimiter = ',')]
    languages: Vec<String>,
    /// The run token the harness generated; every source and database name carries it
    #[arg(long)]
    run: String,
    /// The feature level the run proves: 2 (the level-2 subset, three languages), 3 (the level-3
    /// subset, the same languages with the control scenarios) or 4 (every scenario, the same languages)
    #[arg(long, default_value_t = 4)]
    stores_level: u8,
    /// Accepted because the harness passes it to both profiles; every scenario of the stores
    /// profile is required, so it changes nothing
    #[arg(long)]
    strict: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WhoReply {
    instance: String,
    language: String,
    family: String,
}

#[derive(Deserialize)]
struct PublishReply {
    instance: String,
    ids: Vec<String>,
}

#[derive(Deserialize)]
struct PublishRawReply {
    instance: String,
    published: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StateReply {
    instance: String,
    language: String,
    family: String,
    run: String,
    store: String,
    event_store: String,
    source: String,
    database: Option<String>,
    subscription: String,
    outbox_pending: i64,
    deliveries: Vec<Delivery>,
    markers: BTreeMap<String, bool>,
    #[serde(default)]
    handled: i64,
    #[serde(default)]
    opted_out: u64,
    #[serde(default)]
    paused: bool,
    #[serde(default)]
    paused_by: Option<String>,
    #[serde(default)]
    replay: Vec<ReplayView>,
    #[serde(default)]
    dead_letters: Vec<LetterBrief>,
    #[serde(default)]
    dead_letter_total: i64,
    #[serde(default)]
    dlt: Vec<DltEvent>,
    #[serde(default)]
    dlt_total: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplayView {
    segment: String,
    #[serde(rename = "from")]
    from: String,
    until: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LetterBrief {
    id: String,
    reason: String,
    #[serde(default)]
    event_id: Option<String>,
    #[serde(default)]
    attempts: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DltEvent {
    id: String,
    #[serde(rename = "type")]
    type_name: String,
    #[serde(default)]
    key: Option<String>,
    segment: String,
    position: String,
    headers: BTreeMap<String, String>,
    payload: serde_json::Value,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ControlReply {
    instance: String,
    paused: bool,
    #[serde(default)]
    paused_by: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PoisonReply {
    instance: String,
    published: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AllowReply {
    instance: String,
    allowed: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Delivery {
    id: String,
    segment: String,
    outcome: String,
}

#[derive(Debug, Clone)]
pub(crate) struct Owner {
    pub(crate) instance: String,
    pub(crate) language: String,
}

pub(crate) fn instance(language: &str, family: &str) -> String {
    format!("{language}-{family}")
}

fn source_name(run: &str, family: &str) -> String {
    format!("snodra.interop.{run}.{family}")
}

fn database_name(run: &str) -> String {
    format!("snodra_interop_{run}")
}

fn subscription_name(family: &str) -> String {
    format!("{SERVICE}.interop-{family}")
}

/// The names every run shares: the family sources and the one database the shared families use.
fn names_line(run: &str) -> String {
    format!(
        "sources {} (run {run}), one database {} for {}",
        FAMILIES
            .iter()
            .map(|family| source_name(run, family))
            .collect::<Vec<_>>()
            .join(", "),
        database_name(run),
        SHARED.join(", ")
    )
}

/// The processor of one family, as the hub's control paths name it.
fn processor_name(family: &str) -> String {
    format!("interop-{family}")
}

/// A fresh key that lands on `partition` of the family's source, by the family's own rule.
pub(crate) fn key_on_partition(
    family: &str,
    run: &str,
    partitions: usize,
    partition: &str,
    salt: &str,
) -> Res<String> {
    let want = partition
        .parse::<usize>()
        .map_err(|_| format!("partition {partition:?} is not a number"))?;
    if want >= partitions {
        return Err(format!(
            "partition {partition} is not one of the run's {partitions} partitions"
        ));
    }
    for n in 0..100_000 {
        let key = format!("interop-{run}-{salt}-{n}");
        if partition_of(family, &key, partitions) == want {
            return Ok(key);
        }
    }
    Err(format!(
        "no key of interop-{run}-{salt}-0..99999 lands on partition {partition}"
    ))
}

fn is_shared(family: &str) -> bool {
    SHARED.contains(&family)
}

fn expected_store(family: &str) -> &'static str {
    match family {
        "kafka" | "rabbitmq" => "memory",
        "postgres" => "postgres",
        "mysql" => "mysql",
        "mongo" => "mongo",
        _ => "?",
    }
}

fn expected_event_store(family: &str) -> &'static str {
    if family == "rabbitmq" {
        "rabbitmq-streams"
    } else {
        "kafka"
    }
}

pub async fn run(args: &StoresArgs) -> Res<()> {
    if !(2..=4).contains(&args.stores_level) {
        return Err(format!(
            "--stores-level {} is not a level the stores profile proves (2, 3 or 4)",
            args.stores_level
        ));
    }
    let supported = languages_for(args.stores_level);
    let mut languages = args.languages.clone();
    languages.sort();
    languages.dedup();
    if languages.iter().map(String::as_str).collect::<Vec<_>>() != supported.to_vec() {
        return Err(format!(
            "the stores profile at level {} runs {}; the other languages' store-interop services are \
             a follow-up (got {:?})",
            args.stores_level,
            supported.join(", "),
            args.languages
        ));
    }
    let partitions = languages.len();
    if args.run.is_empty()
        || !args
            .run
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
    {
        return Err(format!(
            "--run {:?} must be lowercase letters and digits only",
            args.run
        ));
    }
    let instances: Vec<String> = languages
        .iter()
        .flat_map(|language| {
            FAMILIES
                .iter()
                .map(move |family| instance(language, family))
        })
        .collect();
    wait_for_instances(&args.hub, &instances).await?;
    println!(
        "ok   topology: {} instances of {SERVICE} ({} x {})",
        instances.len(),
        languages.join(","),
        FAMILIES.join(",")
    );

    let peer = Peer::connect(
        &args.hub,
        Registration {
            service: "store-runner".into(),
            commands: vec![
                "store.runner.Probe".into(),
                "store.runner.SlowStarted".into(),
            ],
            ..Registration::default()
        },
        |peer, request| {
            // The slow command's Send waits for the saga scenario, which answers it after probing
            // the dispatch lease from the other language.
            if request.r#type != "store.runner.SlowStarted" {
                peer.answer(&request.id, &json!({ "probe": true }));
            }
        },
    )
    .await?;
    let keys = find_keys(&peer, &instances).await?;
    println!("ok   routing keys: {} instances addressed", keys.len());
    check_names(&peer, &keys, &languages, &args.run).await?;

    let api = Api::new(&args.hub_api);
    let mut scenarios = 0usize;

    for family in FAMILIES {
        let owners = ready(&peer, &keys, &languages, family, &args.run, partitions).await?;
        outbox_scenario(&peer, &keys, &languages, family, &args.run, partitions).await?;
        println!(
            "ok   {family}: the outbox from each language is consumed by the other through {}",
            if family == "rabbitmq" {
                "one RabbitMQ Streams consumer name (single-active-consumer)"
            } else if family == "kafka" {
                "one Kafka consumer group"
            } else {
                "the shared store"
            }
        );
        scenarios += 1;
        if is_shared(family) {
            let (first, second) = marker_scenario(
                &peer, &keys, &languages, family, &args.run, partitions, &owners,
            )
            .await?;
            println!(
                "ok   {family}: a marker written by {first} skipped {second}'s duplicate delivery"
            );
            scenarios += 1;
        }
    }

    if args.stores_level < 3 {
        // A level-2 library has no processor status, no control plane, no dead letters and no
        // sagas: the level-3 and level-4 scenarios are skipped, and the run proves the eight
        // level-2 ones above.
        println!("ok   names: {}", names_line(&args.run));
        let expected = FAMILIES.len() + SHARED.len();
        if scenarios != expected {
            return Err(format!(
                "{} of {expected} level-2 scenarios ran; the stores profile requires every one",
                scenarios
            ));
        }
        println!(
            "stores: level 2, {} languages, {} scenarios passed across {}, run {}",
            languages.len(),
            scenarios,
            FAMILIES.join(","),
            args.run
        );
        let _ = args.strict;
        return Ok(());
    }

    if args.stores_level == 3 {
        // The level-3 subset: the eight scenarios above over the three languages, then the hub's
        // control plane over the same pairs, with TypeScript in the cross-language ones. A
        // level-3 library has processor status, the control plane and dead letters, so every
        // control scenario runs; it has no sagas, so only the five level-4 saga scenarios are
        // skipped.
        let line = status_scenario(&api, &args.run, &languages).await?;
        println!("ok   status: {line}");
        scenarios += 1;

        let line = pause_scenario(&api, &peer, &keys, &languages, &args.run, partitions).await?;
        println!("ok   pause: {line}");
        scenarios += 1;

        for (family, writer, observer) in [
            ("mysql", "go", "typescript"),
            ("mongo", "typescript", "python"),
        ] {
            let line = cross_pause_scenario(
                &api, &peer, &keys, &languages, &args.run, partitions, family, writer, observer,
            )
            .await?;
            println!("ok   pause: {line}");
            scenarios += 1;
        }

        for (family, language) in [("postgres", "go"), ("mysql", "typescript")] {
            // Three status trains (go 5 s, python 4 s, TypeScript 3 s) make freshness-based
            // executor targeting unreliable: let the hub pick the executor and verify the reset's
            // correctness; `language` is recorded in the ok line for observability only.
            let (line, _) =
                reset_scenario(&api, &peer, &keys, &languages, family, language, false).await?;
            println!("ok   reset: {line}");
            scenarios += 1;
        }

        for (family, park, retry, tag) in [
            ("postgres", "go", "typescript", "cross"),
            ("mongo", "typescript", "python", "cross-reverse"),
            ("mysql", "typescript", "typescript", "typescript"),
            ("mongo", "python", "python", "python"),
        ] {
            let line = dead_letter_scenario(
                &api, &peer, &keys, &languages, family, park, retry, &args.run, partitions, tag,
            )
            .await?;
            println!("ok   dead letter: {line}");
            scenarios += 1;
        }

        let line =
            retry_all_scenario(&api, &peer, &keys, &languages, &args.run, partitions).await?;
        println!("ok   dead letter: {line}");
        scenarios += 1;

        let line = dlt_scenario(&api, &peer, &keys, &languages, &args.run, partitions).await?;
        println!("ok   dead letter: {line}");
        scenarios += 1;

        let line = reset_unsupported_scenario(&api).await?;
        println!("ok   reset: {line}");
        scenarios += 1;

        println!("ok   names: {}", names_line(&args.run));
        let expected = FAMILIES.len() + SHARED.len() + L3_SCENARIOS;
        if scenarios != expected {
            return Err(format!(
                "{} of {expected} level-3 scenarios ran; the stores profile requires every one",
                scenarios
            ));
        }
        println!(
            "stores: level 3, {} languages, {} scenarios passed across {}, run {}",
            languages.len(),
            scenarios,
            FAMILIES.join(","),
            args.run
        );
        let _ = args.strict;
        return Ok(());
    }

    // The hub's own control plane, driven through its dashboard API. Pause and resume reach
    // every instance; a reset is a leased operation the hub reports on; a dead-letter call goes
    // to the instance with the freshest status, whichever language that is.
    let line = status_scenario(&api, &args.run, &languages).await?;
    println!("ok   status: {line}");
    scenarios += 1;

    let line = pause_scenario(&api, &peer, &keys, &languages, &args.run, partitions).await?;
    println!("ok   pause: {line}");
    scenarios += 1;

    // Every Go/Python pairing stays; TypeScript adds the level-3 pairings, as writer and observer.
    for (family, writer, observer) in [
        ("mysql", "go", "python"),
        ("mongo", "python", "go"),
        ("mysql", "go", "typescript"),
        ("mongo", "typescript", "python"),
    ] {
        let line = cross_pause_scenario(
            &api, &peer, &keys, &languages, &args.run, partitions, family, writer, observer,
        )
        .await?;
        println!("ok   pause: {line}");
        scenarios += 1;
    }

    // The hub picks each reset's executor by the freshness of the status reports, which three
    // trains make a matter of chance: every reset's effects are verified, and each language must
    // execute at least one within LEVEL4_RESET_BOUND resets. One line per language, so the count
    // does not depend on how many resets it took.
    let (lines, record) = reset_coverage(&api, &peer, &keys, &languages).await?;
    for line in lines {
        println!("ok   reset: {line}");
        scenarios += 1;
    }
    println!("ok   reset coverage: {record}");

    for (family, park, retry, tag) in [
        ("postgres", "go", "python", "cross"),
        ("mongo", "python", "go", "cross-reverse"),
        ("mysql", "go", "go", "go"),
        ("mongo", "python", "python", "python"),
        ("postgres", "go", "typescript", "cross-ts"),
        ("mongo", "typescript", "python", "cross-ts-reverse"),
        ("mysql", "typescript", "typescript", "typescript"),
    ] {
        let line = dead_letter_scenario(
            &api, &peer, &keys, &languages, family, park, retry, &args.run, partitions, tag,
        )
        .await?;
        println!("ok   dead letter: {line}");
        scenarios += 1;
    }

    let line = retry_all_scenario(&api, &peer, &keys, &languages, &args.run, partitions).await?;
    println!("ok   dead letter: {line}");
    scenarios += 1;

    let line = dlt_scenario(&api, &peer, &keys, &languages, &args.run, partitions).await?;
    println!("ok   dead letter: {line}");
    scenarios += 1;

    let line = reset_unsupported_scenario(&api).await?;
    println!("ok   reset: {line}");
    scenarios += 1;

    for line in crate::saga::run(&peer, &keys, &languages, &args.run, partitions).await? {
        println!("ok   saga: {line}");
        scenarios += 1;
    }

    println!("ok   names: {}", names_line(&args.run));
    let expected = FAMILIES.len() + SHARED.len() + L4_CONTROL_SCENARIOS + SAGA_SCENARIOS;
    if scenarios != expected {
        return Err(format!(
            "{} of {expected} scenarios ran; the stores profile requires every one",
            scenarios
        ));
    }
    println!(
        "stores: level 4, {} languages, {} scenarios passed across {}, run {}",
        languages.len(),
        scenarios,
        FAMILIES.join(","),
        args.run
    );
    // Every scenario is required: --strict changes nothing here, but the harness's contract
    // (INTEROP_STRICT=1) passes it to both profiles, so it stays accepted.
    let _ = args.strict;
    Ok(())
}

/// Wait until the hub lists exactly the expected instances of the probe service.
async fn wait_for_instances(hub: &str, want: &[String]) -> Res<()> {
    let mut want = want.to_vec();
    want.sort();
    let mut last = Vec::new();
    for _ in 0..240 {
        if let Ok(found) = topology(hub).await {
            last = found
                .services
                .iter()
                .filter(|s| s.service_name == SERVICE)
                .flat_map(|s| s.instances.iter().map(|i| i.instance_id.clone()))
                .collect();
            last.sort();
            if last == want {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(format!(
        "the topology shows instances {last:?} of {SERVICE}, expected {want:?}"
    ))
}

/// A routing key per instance: a keyed `Who` whose reply names the instance.
async fn find_keys(peer: &Peer, instances: &[String]) -> Res<BTreeMap<String, String>> {
    let mut keys = BTreeMap::new();
    for n in 0..5000 {
        if keys.len() == instances.len() {
            break;
        }
        let key = format!("key-{n}");
        let reply = call(peer, command("orders.interop.Who", Some(&key), json!({}))).await?;
        let who: WhoReply = serde_json::from_value(reply)
            .map_err(|e| format!("Who answered something else: {e}"))?;
        if who.family.is_empty() || who.language.is_empty() {
            return Err(format!("Who answered {who:?}"));
        }
        let instance = instance(&who.language, &who.family);
        if instance != who.instance {
            return Err(format!(
                "Who answered {} for language {} and family {}",
                who.instance, who.language, who.family
            ));
        }
        if instances.contains(&instance) {
            keys.entry(instance).or_insert(key);
        }
    }
    for instance in instances {
        if !keys.contains_key(instance) {
            return Err(format!(
                "no routing key of key-0..key-4999 reaches {instance}"
            ));
        }
    }
    Ok(keys)
}

/// The identity and names of every instance: the run, the sources and the one shared database.
async fn check_names(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
) -> Res<()> {
    for language in languages {
        for family in FAMILIES {
            let instance = instance(language, family);
            let state = state(peer, keys, &instance, &[]).await?;
            let expected_database = if is_shared(family) {
                Some(database_name(run))
            } else {
                None
            };
            let checks = [
                (state.instance == instance, "instance"),
                (state.language == *language, "language"),
                (state.family == family, "family"),
                (state.run == run, "run"),
                (state.source == source_name(run, family), "source"),
                (
                    state.subscription == subscription_name(family),
                    "subscription",
                ),
                (state.store == expected_store(family), "store"),
                (
                    state.event_store == expected_event_store(family),
                    "event store",
                ),
                (state.database == expected_database, "database"),
            ];
            for (ok, what) in checks {
                if !ok {
                    return Err(format!(
                        "{instance}: the {what} is not the run's: {state:?}"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// One instance's state, checking that the key routed to it.
async fn state(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    markers: &[String],
) -> Res<StateReply> {
    let key = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.State",
            Some(key),
            json!({ "markers": markers }),
        ),
    )
    .await?;
    let state: StateReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: State answered something else: {e}"))?;
    if state.instance != instance {
        return Err(format!(
            "the key of {instance} reached {}: the membership moved",
            state.instance
        ));
    }
    Ok(state)
}

/// The state of every language in one family.
async fn states(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    markers: &[String],
) -> Res<Vec<StateReply>> {
    let mut out = Vec::with_capacity(languages.len());
    for language in languages {
        out.push(state(peer, keys, &instance(language, family), markers).await?);
    }
    Ok(out)
}

/// The ids the `Publish` command appended to the outbox.
async fn publish(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    run: &str,
    family: &str,
    publisher: &str,
    event_keys: &[String],
) -> Res<Vec<String>> {
    let key = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.Publish",
            Some(key),
            json!({
                "family": family,
                "publisher": publisher,
                "run": run,
                "count": event_keys.len(),
                "keys": event_keys,
            }),
        ),
    )
    .await?;
    let reply: PublishReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: Publish answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "the key of {instance} reached {}: the membership moved",
            reply.instance
        ));
    }
    if reply.ids.len() != event_keys.len() {
        return Err(format!(
            "{instance}: published {} of {} events",
            reply.ids.len(),
            event_keys.len()
        ));
    }
    Ok(reply.ids)
}

/// The ids the `PublishRaw` command put into the event store.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn publish_raw(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    run: &str,
    family: &str,
    publisher: &str,
    ids: &[String],
    event_keys: &[String],
) -> Res<Vec<String>> {
    let key = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.PublishRaw",
            Some(key),
            json!({
                "family": family,
                "publisher": publisher,
                "run": run,
                "ids": ids,
                "keys": event_keys,
            }),
        ),
    )
    .await?;
    let reply: PublishRawReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: PublishRaw answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "the key of {instance} reached {}: the membership moved",
            reply.instance
        ));
    }
    if reply.published.len() != ids.len() {
        return Err(format!(
            "{instance}: published {} of {} events directly",
            reply.published.len(),
            ids.len()
        ));
    }
    Ok(reply.published)
}

/// One key per partition, by the family's own rule (murmur2 for Kafka, murmur3 with the stream
/// seed for RabbitMQ).
fn partition_keys(family: &str, run: &str, partitions: usize) -> Vec<String> {
    let mut found: Vec<Option<String>> = vec![None; partitions];
    for n in 0..10_000 {
        if found.iter().all(Option::is_some) {
            break;
        }
        let key = format!("interop-{run}-{n}");
        let partition = partition_of(family, &key, partitions);
        found[partition].get_or_insert(key);
    }
    found
        .into_iter()
        .enumerate()
        .map(|(partition, key)| key.unwrap_or_else(|| panic!("a key for partition {partition}")))
        .collect()
}

fn partition_of(family: &str, key: &str, partitions: usize) -> usize {
    if family == "rabbitmq" {
        (murmur3(key.as_bytes()) as usize) % partitions
    } else {
        let hash = murmur2(key.as_bytes());
        ((hash & 0x7fff_ffff) as usize) % partitions
    }
}

/// Wait until every language owns one partition and return the owner of every segment.
pub(crate) async fn ready(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    run: &str,
    partitions: usize,
) -> Res<BTreeMap<String, Owner>> {
    let event_keys = partition_keys(family, run, partitions);
    let publisher = instance(&languages[0], family);
    let mut last = String::from("no probe event was delivered");
    // Fresh ids on every call: a reset replays the earlier probes, and a rebalance after it may
    // move a partition, so an id an earlier call used could name its old owner.
    let call = uuid::Uuid::new_v4().simple().to_string();
    for attempt in 0..30 {
        let ids: Vec<String> = (0..partitions)
            .map(|partition| format!("ready-{run}-{family}-{call}-{attempt}-{partition}"))
            .collect();
        publish_raw(
            peer,
            keys,
            &publisher,
            run,
            family,
            "probe",
            &ids,
            &event_keys,
        )
        .await?;
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let observed = states(peer, keys, languages, family, &[]).await?;
            let mut owners = BTreeMap::new();
            for state in &observed {
                for delivery in &state.deliveries {
                    if ids.contains(&delivery.id) && delivery.outcome == "handled" {
                        owners.insert(
                            delivery.segment.clone(),
                            Owner {
                                instance: state.instance.clone(),
                                language: state.language.clone(),
                            },
                        );
                    }
                }
            }
            let instances: BTreeSet<&str> = owners.values().map(|o| o.instance.as_str()).collect();
            let segments: BTreeSet<usize> = owners
                .keys()
                .filter_map(|segment| segment.parse::<usize>().ok())
                .collect();
            if segments == (0..partitions).collect::<BTreeSet<usize>>()
                && instances.len() == languages.len()
            {
                return Ok(owners);
            }
            last = format!(
                "segments {:?}, instances {:?}",
                owners.keys().collect::<Vec<_>>(),
                instances
            );
            if tokio::time::Instant::now() >= until {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    Err(format!(
        "{family}: the {} languages never took one partition each ({last})",
        languages.len()
    ))
}

/// Scenario 3: the outbox across languages. Each language appends, both relay and consume, and
/// each reads the other's events exactly once.
async fn outbox_scenario(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    run: &str,
    partitions: usize,
) -> Res<()> {
    let event_keys = partition_keys(family, run, partitions);
    let mut by_publisher: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for language in languages {
        let instance = instance(language, family);
        let ids = publish(peer, keys, &instance, run, family, language, &event_keys).await?;
        by_publisher.insert(language.clone(), ids);
    }
    let all_ids: Vec<String> = by_publisher.values().flatten().cloned().collect();
    let until = tokio::time::Instant::now() + Duration::from_secs(90);
    let observed = loop {
        let observed = states(peer, keys, languages, family, &all_ids).await?;
        let handled = all_ids
            .iter()
            .filter(|id| {
                observed.iter().any(|s| {
                    s.deliveries
                        .iter()
                        .any(|d| &d.id == *id && d.outcome == "handled")
                })
            })
            .count();
        let pending: i64 = observed.iter().map(|s| s.outbox_pending).sum();
        if handled == all_ids.len() && pending == 0 && markers_visible(family, &observed, &all_ids)
        {
            break observed;
        }
        if tokio::time::Instant::now() >= until {
            return Err(format!(
                "{family}: {handled}/{} events handled, {pending} outbox entries pending, markers {:?}",
                all_ids.len(),
                observed
                    .iter()
                    .map(|s| s.markers.clone())
                    .collect::<Vec<_>>()
            ));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    for id in &all_ids {
        let deliveries = deliveries_of(&observed, id);
        if deliveries.len() != 1 || deliveries[0].1.outcome != "handled" {
            return Err(format!(
                "{family}: event {id} was delivered {} times: {deliveries:?}",
                deliveries.len()
            ));
        }
    }
    for (publisher, ids) in &by_publisher {
        let handlers: BTreeSet<&str> = ids
            .iter()
            .flat_map(|id| {
                observed
                    .iter()
                    .filter(move |s| {
                        s.deliveries
                            .iter()
                            .any(|d| &d.id == id && d.outcome == "handled")
                    })
                    .map(|s| s.language.as_str())
            })
            .collect();
        for language in languages {
            if !handlers.contains(language.as_str()) {
                return Err(format!(
                    "{family}: {language} never handled an event {publisher} published (handled by {handlers:?})"
                ));
            }
        }
    }
    let segments: BTreeSet<usize> = observed
        .iter()
        .flat_map(|s| s.deliveries.iter())
        .filter(|d| all_ids.contains(&d.id) && d.outcome == "handled")
        .filter_map(|d| d.segment.parse::<usize>().ok())
        .collect();
    if segments != (0..partitions).collect::<BTreeSet<usize>>() {
        return Err(format!(
            "{family}: the events were delivered on segments {segments:?}, not all {partitions} partitions"
        ));
    }
    if observed.iter().any(|s| s.outbox_pending != 0) {
        return Err(format!(
            "{family}: the outbox did not drain: {:?}",
            observed
                .iter()
                .map(|s| s.outbox_pending)
                .collect::<Vec<_>>()
        ));
    }
    Ok(())
}

/// 4. A marker written by one language makes the other language's copy a duplicate.
async fn marker_scenario(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    run: &str,
    partitions: usize,
    owners: &BTreeMap<String, Owner>,
) -> Res<(String, String)> {
    let event_keys = partition_keys(family, run, partitions);
    let owner0 = owners
        .get("0")
        .expect("readiness names the owner of segment 0");
    let owner1 = owners
        .get("1")
        .expect("readiness names the owner of segment 1");
    if owner0.instance == owner1.instance {
        return Err(format!(
            "{family}: both partitions belong to {}",
            owner0.instance
        ));
    }
    let id = format!("dup-{run}-{family}");
    publish_raw(
        peer,
        keys,
        &owner0.instance,
        run,
        family,
        &owner0.language,
        std::slice::from_ref(&id),
        std::slice::from_ref(&event_keys[0]),
    )
    .await?;
    let until = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let observed = states(peer, keys, languages, family, std::slice::from_ref(&id)).await?;
        let handled = deliveries_of(&observed, &id)
            .iter()
            .filter(|(_, d)| d.outcome == "handled")
            .count();
        let visible = observed.iter().all(|s| s.markers.get(&id) == Some(&true));
        if handled == 1 && visible {
            break;
        }
        if tokio::time::Instant::now() >= until {
            return Err(format!(
                "{family}: the first copy was handled by {handled} instance(s), markers visible {visible}: {observed:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let observed = states(peer, keys, languages, family, std::slice::from_ref(&id)).await?;
    if deliveries_of(&observed, &id)
        .iter()
        .any(|(state, _)| state.instance == owner1.instance)
    {
        return Err(format!(
            "{family}: the other language saw the event before the duplicate was published"
        ));
    }
    publish_raw(
        peer,
        keys,
        &owner1.instance,
        run,
        family,
        &owner1.language,
        std::slice::from_ref(&id),
        std::slice::from_ref(&event_keys[1]),
    )
    .await?;
    let until = tokio::time::Instant::now() + Duration::from_secs(60);
    let observed = loop {
        let observed = states(peer, keys, languages, family, std::slice::from_ref(&id)).await?;
        let duplicate = deliveries_of(&observed, &id)
            .iter()
            .any(|(state, d)| state.instance == owner1.instance && d.outcome == "duplicate");
        if duplicate {
            break observed;
        }
        if tokio::time::Instant::now() >= until {
            return Err(format!(
                "{family}: the duplicate was not skipped by {}: {observed:?}",
                owner1.instance
            ));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let first = deliveries_of(&observed, &id)
        .into_iter()
        .filter(|(state, _)| state.instance == owner0.instance)
        .collect::<Vec<_>>();
    let second = deliveries_of(&observed, &id)
        .into_iter()
        .filter(|(state, _)| state.instance == owner1.instance)
        .collect::<Vec<_>>();
    if first.len() != 1
        || first[0].1.outcome != "handled"
        || second.len() != 1
        || second[0].1.outcome != "duplicate"
    {
        return Err(format!(
            "{family}: the deliveries are {:?} on {} and {:?} on {}",
            first.iter().map(|(_, d)| &d.outcome).collect::<Vec<_>>(),
            owner0.instance,
            second.iter().map(|(_, d)| &d.outcome).collect::<Vec<_>>(),
            owner1.instance
        ));
    }
    if observed.iter().any(|s| s.markers.get(&id) != Some(&true)) {
        return Err(format!(
            "{family}: the marker of {id} is not visible in every shared store: {observed:?}"
        ));
    }
    Ok((owner0.language.clone(), owner1.language.clone()))
}

/// One scenario: the hub's status view of every family, which every other control scenario reads
/// back.
async fn status_scenario(api: &Api, run: &str, languages: &[String]) -> Res<String> {
    let expected = languages.len();
    for family in FAMILIES {
        let processor = processor_name(family);
        let p = wait_processor(api, &processor, Duration::from_secs(30), |p| {
            p.instances_reporting as usize == expected && p.state == "RUNNING"
        })
        .await?;
        if p.instances_reporting as usize != expected {
            return Err(format!(
                "{processor}: the hub sees {} instance(s), not {expected}: {p:?}",
                p.instances_reporting
            ));
        }
        if p.subscription != subscription_name(family)
            || p.source != source_name(run, family)
            || p.event_store != expected_event_store(family)
        {
            return Err(format!(
                "{processor}: the hub's names are not the run's: {p:?}"
            ));
        }
        if p.dead_letter_mode
            != if family == "rabbitmq" {
                "event-store"
            } else {
                "collection"
            }
        {
            return Err(format!(
                "{processor}: the dead-letter mode is {:?}",
                p.dead_letter_mode
            ));
        }
        if !p.can("lag") {
            return Err(format!(
                "{processor}: the hub reports no lag capability: {:?}",
                p.capabilities
            ));
        }
        if family != "rabbitmq" && !p.can("replay") {
            return Err(format!(
                "{processor}: the hub reports no replay capability: {:?}",
                p.capabilities
            ));
        }
        if family == "rabbitmq" {
            if p.can("replay") {
                return Err(format!(
                    "{processor}: the hub reports replay, but this broker has no management API: {:?}",
                    p.capabilities
                ));
            }
            if !p.can("native-dead-letter") {
                return Err(format!(
                    "{processor}: the hub reports no native-dead-letter capability: {:?}",
                    p.capabilities
                ));
            }
        }
        if p.state != "RUNNING" {
            return Err(format!("{processor}: the hub's state is {:?}", p.state));
        }
        for language in languages {
            let instance = instance(language, family);
            let report = p
                .instance(&instance)
                .ok_or_else(|| format!("{processor}: the hub reports no {instance}"))?;
            if report.report.state != "RUNNING"
                || report.report.event_store != expected_event_store(family)
            {
                return Err(format!("{instance}: the hub's report is {report:?}"));
            }
        }
    }
    Ok(format!(
        "the hub reports every family's processor with its event store, capabilities and mode ({})",
        FAMILIES
            .iter()
            .map(|f| format!("{}:{}", f, expected_event_store(f)))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

/// The hub's pause fan-out stops both languages' consumers and its resume starts them again: the
/// report names both instances, the status reflects PAUSED/RUNNING, and nothing is handled while
/// paused.
async fn pause_scenario(
    api: &Api,
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
) -> Res<String> {
    let family = "postgres";
    let processor = processor_name(family);
    let expected: BTreeSet<String> = languages
        .iter()
        .map(|language| instance(language, family))
        .collect();

    let (status, report, body) = api.pause(&processor).await?;
    if status != 200 {
        return Err(format!("POST pause {processor}: {status} {body}"));
    }
    check_pause(&report, "pause", &expected)?;
    wait_processor(api, &processor, Duration::from_secs(15), |p| {
        p.state == "PAUSED" && p.instances.iter().all(|i| i.report.state == "PAUSED")
    })
    .await
    .map_err(|e| format!("after pause: {e}"))?;

    let event_keys = partition_keys(family, run, partitions);
    let ids = [format!("pause-{run}-0"), format!("pause-{run}-1")];
    let publisher = instance(&languages[0], family);
    publish_raw(
        peer,
        keys,
        &publisher,
        run,
        family,
        "pause",
        &ids,
        &event_keys,
    )
    .await?;
    assert_not_delivered(peer, keys, languages, family, &ids, Duration::from_secs(3))
        .await
        .map_err(|e| format!("a paused instance {e}"))?;

    let (status, report, body) = api.resume(&processor).await?;
    if status != 200 {
        return Err(format!("POST resume {processor}: {status} {body}"));
    }
    check_pause(&report, "resume", &expected)?;
    wait_handled(peer, keys, languages, family, &ids, Duration::from_secs(60)).await?;
    wait_processor(api, &processor, Duration::from_secs(15), |p| {
        p.state == "RUNNING"
    })
    .await?;
    Ok(format!(
        "the hub paused {processor} on every instance ({} acknowledged) and resume delivered the events published while paused",
        report.acknowledged
    ))
}

/// A pause one language persists in the shared control store is read and obeyed by the other:
/// `writer`'s probe writes it, `observer`'s status becomes PAUSED, its consumer handles nothing,
/// and the hub's resume releases both. The event is keyed to a partition `observer` owns.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn cross_pause_scenario(
    api: &Api,
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
    family: &str,
    writer: &str,
    observer: &str,
) -> Res<String> {
    let processor = processor_name(family);
    let owners = ready(peer, keys, languages, family, run, partitions).await?;
    let (partition, owner) = owners
        .iter()
        .find(|(_, owner)| owner.language == observer)
        .map(|(partition, owner)| (partition.clone(), owner.clone()))
        .ok_or_else(|| format!("{family}: {observer} never owned a partition"))?;
    let key = key_on_partition(
        family,
        run,
        partitions,
        &partition,
        &format!("cross-pause-{writer}-{observer}"),
    )?;
    // The observer is in the id: a run pauses one family more than once from the same writer.
    let id = format!("cross-pause-{run}-{writer}-{observer}");

    let reply = control_set(
        peer,
        keys,
        &instance(writer, family),
        family,
        run,
        true,
        writer,
    )
    .await?;
    if reply.instance != instance(writer, family)
        || !reply.paused
        || reply.paused_by.as_deref() != Some(writer)
    {
        return Err(format!(
            "the {writer} instance did not persist the pause: {reply:?}"
        ));
    }
    let started = tokio::time::Instant::now();
    let observed = instance(observer, family);
    let mut last = String::from("not read yet");
    loop {
        let state = state(peer, keys, &observed, &[]).await?;
        if state.paused {
            if state.paused_by.as_deref() != Some(writer) {
                return Err(format!(
                    "{observed} reads paused by {:?}, not by {writer}",
                    state.paused_by
                ));
            }
            break;
        }
        if started.elapsed() >= Duration::from_secs(15) {
            return Err(format!(
                "{observed} never read the pause {writer} persisted (last: {last})"
            ));
        }
        last = format!("{} ms", started.elapsed().as_millis());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    wait_processor(api, &processor, Duration::from_secs(15), |p| {
        p.state == "PAUSED"
            && p.instance(&observed)
                .is_some_and(|i| i.report.state == "PAUSED")
    })
    .await
    .map_err(|e| format!("after {writer}'s pause: {e}"))?;
    let converged = started.elapsed();

    publish_raw(
        peer,
        keys,
        &owner.instance,
        run,
        family,
        "cross-pause",
        std::slice::from_ref(&id),
        std::slice::from_ref(&key),
    )
    .await?;
    assert_not_delivered(
        peer,
        keys,
        languages,
        family,
        std::slice::from_ref(&id),
        Duration::from_secs(3),
    )
    .await
    .map_err(|e| format!("{observed} while paused: {e}"))?;

    let (status, report, body) = api.resume(&processor).await?;
    if status != 200 {
        return Err(format!("POST resume {processor}: {status} {body}"));
    }
    let expected: BTreeSet<String> = languages
        .iter()
        .map(|language| instance(language, family))
        .collect();
    check_pause(&report, "resume", &expected)?;
    wait_handled(
        peer,
        keys,
        languages,
        family,
        std::slice::from_ref(&id),
        Duration::from_secs(60),
    )
    .await?;
    Ok(format!(
        "{writer}'s pause of {processor} reached {observer}'s status and consumer in {:.1}s, and the hub's resume delivered the event",
        converged.as_secs_f64()
    ))
}

/// Resets until each language has executed one, at most LEVEL4_RESET_BOUND times, rotating over
/// LEVEL4_RESET_FAMILIES; every reset is verified by `reset_scenario`. Returns one line per
/// language, naming the reset it executed, and the record of the run: how many resets the
/// coverage took and the executors in order (not a scenario, so the count stays fixed).
async fn reset_coverage(
    api: &Api,
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
) -> Res<(Vec<String>, String)> {
    let mut executed: BTreeMap<String, String> = BTreeMap::new();
    let mut seen: Vec<String> = Vec::new();
    for attempt in 0..LEVEL4_RESET_BOUND {
        let family = LEVEL4_RESET_FAMILIES[attempt % LEVEL4_RESET_FAMILIES.len()];
        let (line, executor) =
            reset_scenario(api, peer, keys, languages, family, &languages[0], true).await?;
        let language = languages
            .iter()
            .find(|language| instance(language, family) == executor)
            .ok_or_else(|| {
                format!("the reset's executor {executor} is no language's {family} instance")
            })?;
        seen.push(executor.clone());
        executed
            .entry(language.clone())
            .or_insert_with(|| format!("reset {} of the run: {line}", attempt + 1));
        if executed.len() == languages.len() {
            let resets = attempt + 1;
            let lines = languages
                .iter()
                .map(|language| format!("{language} executed {}", executed[language]))
                .collect();
            let record = format!(
                "each language executed a reset within {resets} of at most {LEVEL4_RESET_BOUND} resets (executors {})",
                seen.join(", ")
            );
            return Ok((lines, record));
        }
    }
    let missing: Vec<&str> = languages
        .iter()
        .filter(|language| !executed.contains_key(*language))
        .map(String::as_str)
        .collect();
    Err(format!(
        "{} executed no reset within {LEVEL4_RESET_BOUND} resets; the executors seen were {seen:?}",
        missing.join(" and ")
    ))
}

/// The hub's leased reset of `family`'s processor on the executor the hub picks: pause, reset to
/// earliest, the status's replay flags and positions, resume, and the handlers' counts (the
/// opt-out handler does not run again). `language` names the fallback executor when the report
/// names none. Returns the line and the executor.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn reset_scenario(
    api: &Api,
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    language: &str,
    // When true, the reset is sent at a moment independent of any status report (see
    // LEVEL4_RESET_BOUND): after every instance reported PAUSED, and a random delay later. Level 3
    // passes false and sends it once the aggregate turns PAUSED; both let the hub pick.
    independent: bool,
) -> Res<(String, String)> {
    let processor = processor_name(family);
    let preferred_executor = instance(language, family);
    let expected: BTreeSet<String> = languages
        .iter()
        .map(|language| instance(language, family))
        .collect();

    let (status, report, body) = api.pause(&processor).await?;
    if status != 200 {
        return Err(format!("POST pause {processor}: {status} {body}"));
    }
    check_pause(&report, "pause", &expected)?;
    wait_processor(api, &processor, Duration::from_secs(15), |p| {
        p.state == "PAUSED"
    })
    .await?;
    if independent {
        // The hub's aggregate is PAUSED once one instance reports it; wait for every one.
        wait_processor(api, &processor, Duration::from_secs(15), |p| {
            p.instances.len() == expected.len()
                && p.instances
                    .iter()
                    .all(|i| expected.contains(&i.instance_id) && i.report.state == "PAUSED")
        })
        .await
        .map_err(|e| format!("waiting for every instance to report PAUSED: {e}"))?;
    }

    let before = states(peer, keys, languages, family, &[]).await?;
    // Every instance must have a non-zero opt-out count, so the post-replay assertion is never
    // vacuous whichever one executes.
    if before.iter().any(|s| s.opted_out == 0) {
        let counts: Vec<_> = before.iter().map(|s| (&s.instance, s.opted_out)).collect();
        return Err(format!(
            "one or more opt-out handler counts are 0 before the reset: {counts:?}; the replay assertion would be vacuous",
        ));
    }

    if independent {
        tokio::time::sleep(random_delay(RESET_DELAY_MAX)).await;
    }
    let (status, reset, body) = api.reset(&processor, json!("earliest")).await?;
    if status != 200 {
        return Err(format!("POST reset {processor}: {status} {body}"));
    }
    if reset.outcome != "ok"
        || !reset.replay
        || reset.ranges.is_empty()
        || reset.markers_deleted == 0
        || reset.reset_handlers != 1
    {
        return Err(format!(
            "the hub's reset report is not the expected one: {body}"
        ));
    }
    // The executor the hub picked.
    let executor = reset
        .executed_by
        .clone()
        .unwrap_or_else(|| preferred_executor.clone());
    let before_executor = before
        .iter()
        .find(|state| state.instance == executor)
        .ok_or_else(|| format!("the executor {executor} is not in the state replies"))?;
    let before_other = before
        .iter()
        .find(|state| state.instance != executor)
        .ok_or_else(|| format!("only {executor} answered the state"))?;
    for instance in &reset.instances {
        if instance.prepare.result != "ok"
            || instance
                .finish
                .as_ref()
                .is_none_or(|finish| finish.result != "ok")
        {
            return Err(format!(
                "{} did not prepare and finish the reset: {body}",
                instance.instance_id
            ));
        }
    }
    let prepared: BTreeSet<&str> = reset
        .instances
        .iter()
        .map(|instance| instance.instance_id.as_str())
        .collect();
    if prepared.is_empty() || prepared != expected.iter().map(String::as_str).collect() {
        return Err(format!(
            "the reset report names {prepared:?}, expected {expected:?}: {body}"
        ));
    }

    let observed = wait_processor(api, &processor, Duration::from_secs(15), |p| {
        p.state == "PAUSED"
            && p.instance(&executor).is_some_and(|i| {
                i.report.replaying
                    && i.report
                        .segments
                        .iter()
                        .any(|segment| !segment.replay_until.is_empty())
                    // Also wait for the executor's status to report each range's committed
                    // position: a segment assigned again by the reset may report none until the
                    // instance's next refresh. The check below still requires it.
                    && reset.ranges.iter().all(|range| {
                        i.report.segments.iter().all(|segment| {
                            segment.segment != range.segment || segment.committed == range.from
                        })
                    })
            })
            && reset.ranges.iter().all(|range| {
                p.instances.iter().any(|instance| {
                    instance.report.segments.iter().any(|segment| {
                        segment.segment == range.segment && segment.replay_until == range.until
                    })
                })
            })
            // And for every instance that reports a range's segment to report its replayUntil, as
            // the check below requires: the reset's rebalance moves segments, and an instance's
            // report from before its new assignment still lists a segment it no longer holds,
            // without the range.
            && reset.ranges.iter().all(|range| {
                p.instances.iter().all(|instance| {
                    instance.report.segments.iter().all(|segment| {
                        segment.segment != range.segment || segment.replay_until == range.until
                    })
                })
            })
    })
    .await
    .map_err(|e| format!("after the reset: {e}"))?;
    let control = state(peer, keys, &executor, &[]).await?;
    for range in &reset.ranges {
        if !control.replay.iter().any(|open| {
            open.segment == range.segment && open.from == range.from && open.until == range.until
        }) {
            return Err(format!(
                "{executor}: its control state does not hold the reset's range {}:{}..{}: {:?}",
                range.segment, range.from, range.until, control.replay
            ));
        }
    }
    let mut replayed = 0usize;
    for range in &reset.ranges {
        let mut checked = false;
        for instance in &observed.instances {
            let Some(segment) = instance
                .report
                .segments
                .iter()
                .find(|segment| segment.segment == range.segment)
            else {
                continue;
            };
            checked = true;
            if segment.replay_until != range.until {
                return Err(format!(
                    "{}: segment {} replays until {:?}, not {:?}",
                    instance.instance_id, range.segment, segment.replay_until, range.until
                ));
            }
            if instance.instance_id == executor && segment.committed != range.from {
                return Err(format!(
                    "{executor}: segment {} is committed at {:?}, not at the reset's {:?}",
                    range.segment, segment.committed, range.from
                ));
            }
            break;
        }
        if !checked {
            return Err(format!(
                "{executor}: no instance's status holds the reset's segment {}: {observed:?}",
                range.segment
            ));
        }
        replayed += 1;
    }
    if replayed != reset.ranges.len() {
        return Err(format!(
            "{executor}: {replayed} of {} reset ranges are reflected in the status",
            reset.ranges.len()
        ));
    }

    let (status, report, body) = api.resume(&processor).await?;
    if status != 200 {
        return Err(format!("POST resume {processor}: {status} {body}"));
    }
    check_pause(&report, "resume", &expected)?;
    wait_processor(api, &processor, Duration::from_secs(60), |p| !p.replaying)
        .await
        .map_err(|e| format!("while replaying: {e}"))?;
    let after = states(peer, keys, languages, family, &[]).await?;
    let after_executor = after
        .iter()
        .find(|state| state.instance == executor)
        .ok_or_else(|| format!("the executor {executor} is not in the state replies"))?;
    let after_other = after
        .iter()
        .find(|state| state.instance != executor)
        .ok_or_else(|| format!("only {executor} answered the state"))?;
    if after_executor.handled <= before_executor.handled {
        return Err(format!(
            "{executor}: the replay added no handled delivery ({} before, {} after)",
            before_executor.handled, after_executor.handled
        ));
    }
    for (stage, state, previous) in [
        ("executor", after_executor, before_executor),
        ("other instance", after_other, before_other),
    ] {
        if state.opted_out != previous.opted_out {
            return Err(format!(
                "{stage} {}: the replay ran the opt-out handler ({} before, {} after)",
                state.instance, previous.opted_out, state.opted_out
            ));
        }
    }
    let line = format!(
        "the hub executed a paused reset of {processor} on {executor} ({} ranges, {} markers deleted, {} handler), replayed {} until {} after resume, and the opt-out handler did not run again",
        reset.ranges.len(),
        reset.markers_deleted,
        reset.reset_handlers,
        replayed,
        reset
            .ranges
            .iter()
            .map(|range| format!("{}:{}..{}", range.segment, range.from, range.until))
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok((line, executor))
}

/// A dead letter parked by `park` is retried by `retry` through the hub: the letter's process,
/// the retry's instance, the marker and the delivery prove both languages share the store.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn dead_letter_scenario(
    api: &Api,
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    park: &str,
    retry: &str,
    run: &str,
    partitions: usize,
    tag: &str,
) -> Res<String> {
    let processor = processor_name(family);
    let owners = ready(peer, keys, languages, family, run, partitions).await?;
    let (partition, _) = owners
        .iter()
        .find(|(_, owner)| owner.language == park)
        .map(|(partition, owner)| (partition.clone(), owner.clone()))
        .ok_or_else(|| format!("{family}: {park} never owned a partition"))?;
    let key = key_on_partition(family, run, partitions, &partition, tag)?;
    let id = format!("dl-{run}-{family}-{tag}");
    let reply = poison(
        peer,
        keys,
        &instance(park, family),
        family,
        run,
        park,
        &id,
        &key,
    )
    .await?;
    if reply.published != id {
        return Err(format!(
            "{processor}: the poison event was not published: {reply:?}"
        ));
    }
    let letter = wait_letter(peer, keys, languages, family, &id, Duration::from_secs(60)).await?;
    if letter.reason != "HANDLER_FAILED"
        || letter.event_id.as_deref() != Some(id.as_str())
        || letter.attempts == 0
    {
        return Err(format!("{processor}: the parked letter is {letter:?}"));
    }

    allow(
        peer,
        keys,
        languages,
        family,
        run,
        std::slice::from_ref(&id),
    )
    .await?;
    let retried = instance(retry, family);
    // Three status trains (5, 4 and 3 s) line up every 60 s, and a 1.5 s lead for a given
    // instance opens within that cycle for every phase: the wait spans it with a margin.
    api.wait_freshest(&processor, &retried, 1_500, Duration::from_secs(75))
        .await?;
    let (status, report, body) = api.retry(&processor, &letter.id).await?;
    if status != 200 || report.result != "Retried" || report.instance_id != retried {
        return Err(format!(
            "POST retry {} as {retried}: {status} {body}",
            letter.id
        ));
    }

    let retried_instance = report.instance_id.clone();
    let parking_instance = instance(park, family);
    let started = tokio::time::Instant::now();
    loop {
        let observed = states(peer, keys, languages, family, std::slice::from_ref(&id)).await?;
        let gone = observed.iter().all(|state| {
            !state
                .dead_letters
                .iter()
                .any(|letter| letter.id == report.letter_id)
                && state.dead_letter_total == 0
        });
        let handled = observed.iter().any(|state| {
            state.instance == retried_instance
                && state
                    .deliveries
                    .iter()
                    .any(|delivery| delivery.id == id && delivery.outcome == "handled")
        });
        let marked = observed
            .iter()
            .all(|state| state.markers.get(&id) == Some(&true));
        let parking = observed
            .iter()
            .find(|state| state.instance == parking_instance)
            .ok_or_else(|| format!("{parking_instance} is not in the state replies"))?;
        let parking_ok = !parking
            .dead_letters
            .iter()
            .any(|letter| letter.id == report.letter_id)
            && parking.markers.get(&id) == Some(&true);
        if gone && handled && marked && parking_ok {
            return Ok(format!(
                "{park} parked a letter on {family} and the hub retried it on {retried_instance}: {id}"
            ));
        }
        if started.elapsed() >= Duration::from_secs(60) {
            return Err(format!(
                "{processor}: the retried letter {id} is gone {gone}, handled by {retried_instance} {handled}, marked {marked}, the parking instance {parking_instance} ok {parking_ok}: {observed:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// `retry-all` retries every letter of the processor; a handler that fails again leaves both in
/// place, and `DELETE` discards them: the hub's counts and the store's emptiness are asserted.
async fn retry_all_scenario(
    api: &Api,
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
) -> Res<String> {
    let family = "mongo";
    let processor = processor_name(family);
    let owners = ready(peer, keys, languages, family, run, partitions).await?;
    let mut ids = Vec::new();
    let mut segments: Vec<String> = owners.keys().cloned().collect();
    segments.sort();
    for (index, partition) in segments.iter().enumerate() {
        let key = key_on_partition(
            family,
            run,
            partitions,
            partition,
            &format!("retry-all-{index}"),
        )?;
        let id = format!("retry-all-{run}-{index}");
        let publisher = owners
            .get(partition)
            .map(|owner| owner.language.clone())
            .unwrap_or_else(|| "go".to_string());
        poison(
            peer,
            keys,
            &instance(&publisher, family),
            family,
            run,
            &publisher,
            &id,
            &key,
        )
        .await?;
        ids.push(id);
    }
    let mut letters = Vec::new();
    for id in &ids {
        letters
            .push(wait_letter(peer, keys, languages, family, id, Duration::from_secs(60)).await?);
    }
    let (status, report, body) = api.retry_all(&processor).await?;
    if status != 200
        || report.retried != 0
        || report.failed != ids.len() as u32
        || report.blocked != 0
        || report.skipped != 0
    {
        return Err(format!("POST retry-all {processor}: {status} {body}"));
    }
    let observed = states(peer, keys, languages, family, &[]).await?;
    for state in &observed {
        if state.dead_letter_total != ids.len() as i64 {
            return Err(format!(
                "{}: retry-all left {} letters, expected {}",
                state.instance,
                state.dead_letter_total,
                ids.len()
            ));
        }
    }
    for id in &ids {
        if !observed.iter().any(|state| {
            state
                .dead_letters
                .iter()
                .any(|letter| letter.event_id.as_deref() == Some(id.as_str()))
        }) {
            return Err(format!("{processor}: retry-all lost the letter of {id}"));
        }
    }
    for letter in &letters {
        let (status, report, body) = api.discard(&processor, &letter.id).await?;
        if status != 200 || !report.discarded {
            return Err(format!("DELETE {}: {status} {body}", letter.id));
        }
    }
    let observed = states(peer, keys, languages, family, &[]).await?;
    if let Some(state) = observed
        .iter()
        .find(|state| !state.dead_letters.is_empty() || state.dead_letter_total != 0)
    {
        return Err(format!(
            "{processor}: the discarded letters are still listed on {}: {:?}",
            state.instance, state.dead_letters
        ));
    }
    Ok(format!(
        "retry-all retried {} letters on {processor} ({} failed again and stayed) and discard removed them",
        ids.len(),
        report.failed
    ))
}

/// The RabbitMQ processor uses the event-store dead-letter mode: a record no handler can take is
/// published to `<source>.dlt` with the six `snodra-dlt-*` headers and keyed payload, and the hub
/// lists no collection letter for it.
async fn dlt_scenario(
    api: &Api,
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
) -> Res<String> {
    let family = "rabbitmq";
    let processor = processor_name(family);
    let owner = state(peer, keys, &instance(&languages[0], family), &[])
        .await?
        .instance;
    let key = key_on_partition(family, run, partitions, "0", "dlt")?;
    let id = format!("dlt-{run}");
    poison(peer, keys, &owner, family, run, &languages[0], &id, &key).await?;

    let started = tokio::time::Instant::now();
    let mut last = String::from("no dead-letter event");
    loop {
        let observed = states(peer, keys, languages, family, &[]).await?;
        if let Some((state, event)) = observed.iter().find_map(|state| {
            state
                .dlt
                .iter()
                .find(|event| event.id == id)
                .map(|event| (state, event))
        }) {
            let topic = source_name(run, family);
            let expected = [
                ("snodra-dlt-processor", processor.as_str()),
                ("snodra-dlt-reason", "HANDLER_FAILED"),
                ("snodra-dlt-original-topic", topic.as_str()),
            ];
            for (name, want) in expected {
                if event.headers.get(name).map(String::as_str) != Some(want) {
                    return Err(format!(
                        "{processor}: the dead-letter event's {name} is {:?}, not {want:?}: {:?}",
                        event.headers.get(name),
                        event.headers
                    ));
                }
            }
            for name in [
                "snodra-dlt-error",
                "snodra-dlt-original-partition",
                "snodra-dlt-original-offset",
            ] {
                if event.headers.get(name).is_none_or(|value| value.is_empty()) {
                    return Err(format!(
                        "{processor}: the dead-letter event has no {name}: {:?}",
                        event.headers
                    ));
                }
            }
            if event.type_name != EVENT_TYPE {
                return Err(format!(
                    "{processor}: the dead-letter event's type is {:?}",
                    event.type_name
                ));
            }
            if event.key.as_deref() != Some(key.as_str()) {
                return Err(format!(
                    "{processor}: the dead-letter event's key is {:?}, not {key:?}",
                    event.key
                ));
            }
            if event.payload.get("id").and_then(|v| v.as_str()) != Some(id.as_str()) {
                return Err(format!(
                    "{processor}: the dead-letter event's payload is {:?}",
                    event.payload
                ));
            }
            let (status, letters) = api.letters(&processor, 50).await?;
            if status != 400 || letters.get("code").and_then(|v| v.as_str()) != Some("INVALID") {
                return Err(format!(
                    "{processor}: the hub lists dead letters in event-store mode ({status}): {letters}"
                ));
            }
            if state
                .dead_letters
                .iter()
                .any(|letter| letter.event_id.as_deref() == Some(id.as_str()))
            {
                return Err(format!(
                    "{processor}: the event is also a collection letter on {}",
                    state.instance
                ));
            }
            if state.dlt_total == 0 {
                return Err(format!(
                    "{}: the dead-letter event is listed but the count is 0",
                    state.instance
                ));
            }
            return Ok(format!(
                "{processor} published {id} to its dead-letter source ({} bytes on {}:{}), with the six snodra-dlt-* headers, and the hub keeps no collection letter",
                event.payload.to_string().len(),
                event.segment,
                event.position
            ));
        }
        if started.elapsed() >= Duration::from_secs(90) {
            return Err(format!(
                "{processor}: no dead-letter event for {id} arrived ({last})"
            ));
        }
        last = format!("{} states read", observed.len());
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The RabbitMQ broker has no management API, so its event store does not declare replay: the hub
/// refuses the reset before asking any instance and names the capability.
async fn reset_unsupported_scenario(api: &Api) -> Res<String> {
    let processor = processor_name("rabbitmq");
    let (status, _, body) = api.reset(&processor, json!("earliest")).await?;
    let message = body
        .get("error")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let asked = body
        .get("instances")
        .and_then(|v| v.as_array())
        .is_some_and(|instances| !instances.is_empty());
    let executed = body.get("executedBy").is_some_and(|value| !value.is_null());
    if status != 409
        || body.get("code").and_then(|v| v.as_str()) != Some("UNSUPPORTED")
        || !message.contains("rabbitmq-streams")
        || !message.contains("replay")
        || asked
        || executed
    {
        return Err(format!(
            "POST reset {processor}: {status} {body} (capability named: {}, instances asked: {asked}, executed: {executed})",
            message.contains("rabbitmq-streams")
        ));
    }
    Ok(format!(
        "the hub refused the reset of {processor} with 409 UNSUPPORTED before asking any instance, naming the missing capability: {message}"
    ))
}

/// The expected instances and results of a pause or resume report.
fn check_pause(
    report: &crate::hub::PauseReport,
    action: &str,
    expected: &BTreeSet<String>,
) -> Res<()> {
    if report.action != action || report.acknowledged != expected.len() as u32 || report.failed != 0
    {
        return Err(format!("the {action} report is {report:?}"));
    }
    let got: BTreeSet<&str> = report
        .instances
        .iter()
        .map(|i| i.instance_id.as_str())
        .collect();
    if got != expected.iter().map(String::as_str).collect() {
        return Err(format!(
            "the {action} report names {got:?}, expected {expected:?}"
        ));
    }
    for instance in &report.instances {
        if instance.result != "ok" {
            return Err(format!(
                "{} answered {} to {action}: {:?}",
                instance.instance_id, instance.result, instance.message
            ));
        }
    }
    Ok(())
}

/// Waits for the processor's aggregate to satisfy `ok`.
async fn wait_processor(
    api: &Api,
    processor: &str,
    limit: Duration,
    ok: impl Fn(&crate::hub::ProcessorAggregate) -> bool,
) -> Res<crate::hub::ProcessorAggregate> {
    let deadline = tokio::time::Instant::now() + limit;
    let mut last = String::new();
    loop {
        let aggregate = api.processor(crate::hub::SERVICE, processor).await?;
        if ok(&aggregate) {
            return Ok(aggregate);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{processor} did not reach the expected state within {limit:?} (last {last:?})"
            ));
        }
        last = format!("{:?}", aggregate.state);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Writes a pause or resume directly into the shared control store through one instance's probe
/// command: the other language's instance reads it on its own poll.
async fn control_set(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    paused: bool,
    by: &str,
) -> Res<ControlReply> {
    let key = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.ControlSet",
            Some(key),
            json!({"family": family, "run": run, "paused": paused, "by": by}),
        ),
    )
    .await?;
    let reply: ControlReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: ControlSet answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "ControlSet for {instance} reached {}: the membership moved",
            reply.instance
        ));
    }
    Ok(reply)
}

/// Publishes one poison event through an instance's event store.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn poison(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    publisher: &str,
    id: &str,
    key: &str,
) -> Res<PoisonReply> {
    let routing = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.Poison",
            Some(routing),
            json!({
                "family": family,
                "publisher": publisher,
                "run": run,
                "id": id,
                "key": key,
            }),
        ),
    )
    .await?;
    let reply: PoisonReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: Poison answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "Poison for {instance} reached {}: the membership moved",
            reply.instance
        ));
    }
    Ok(reply)
}

/// Lets the poison ids through on every instance of the family, so whichever the hub picks for a
/// retry can handle the record.
async fn allow(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    run: &str,
    ids: &[String],
) -> Res<()> {
    for language in languages {
        let instance = instance(language, family);
        let routing = keys
            .get(&instance)
            .ok_or_else(|| format!("no routing key for {instance}"))?;
        let reply = call(
            peer,
            command(
                "orders.interop.Allow",
                Some(routing),
                json!({"family": family, "run": run, "ids": ids}),
            ),
        )
        .await?;
        let reply: AllowReply = serde_json::from_value(reply)
            .map_err(|e| format!("{instance}: Allow answered something else: {e}"))?;
        if reply.instance != instance || reply.allowed == 0 {
            return Err(format!("{instance}: Allow did not take the ids: {reply:?}"));
        }
    }
    Ok(())
}

/// Waits until every instance lists the letter of `event_id`.
async fn wait_letter(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    event_id: &str,
    limit: Duration,
) -> Res<LetterBrief> {
    let deadline = tokio::time::Instant::now() + limit;
    let mut last = String::from("no letter");
    loop {
        let observed = states(peer, keys, languages, family, &[]).await?;
        let mut found: Option<LetterBrief> = None;
        let mut seen = 0usize;
        for state in &observed {
            if let Some(letter) = state
                .dead_letters
                .iter()
                .find(|letter| letter.event_id.as_deref() == Some(event_id))
            {
                seen += 1;
                found = Some(letter.clone());
                last = format!("{} lists {}", state.instance, letter.id);
            }
        }
        if let (Some(letter), true) = (found, seen == observed.len()) {
            return Ok(letter);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{family}: no every-instance letter for {event_id} within {limit:?} ({last})"
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Polls for `window` and fails if any instance records a delivery of one of `ids`: a bounded
/// absence check while a processor is paused, never one fixed sleep.
async fn assert_not_delivered(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    ids: &[String],
    window: Duration,
) -> Res<()> {
    let deadline = tokio::time::Instant::now() + window;
    loop {
        let observed = states(peer, keys, languages, family, &[]).await?;
        for state in &observed {
            if let Some(delivery) = state
                .deliveries
                .iter()
                .find(|delivery| ids.contains(&delivery.id))
            {
                return Err(format!(
                    "{} delivered {} ({:?})",
                    state.instance, delivery.id, delivery.outcome
                ));
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Waits until every id has a handled delivery on some instance.
async fn wait_handled(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    ids: &[String],
    limit: Duration,
) -> Res<()> {
    let deadline = tokio::time::Instant::now() + limit;
    let mut last = 0usize;
    loop {
        let observed = states(peer, keys, languages, family, &[]).await?;
        let handled = ids
            .iter()
            .filter(|id| {
                observed.iter().any(|state| {
                    state
                        .deliveries
                        .iter()
                        .any(|delivery| &delivery.id == *id && delivery.outcome == "handled")
                })
            })
            .count();
        if handled == ids.len() {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{family}: {last}/{} events were handled within {limit:?}",
                ids.len()
            ));
        }
        last = handled;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Whether every event's marker is visible where the store shares it: on the handling instance
/// always, on both instances when the message store is shared.
fn markers_visible(family: &str, observed: &[StateReply], ids: &[String]) -> bool {
    for id in ids {
        let handlers: Vec<&StateReply> = observed
            .iter()
            .filter(|state| {
                state
                    .deliveries
                    .iter()
                    .any(|delivery| &delivery.id == id && delivery.outcome == "handled")
            })
            .collect();
        if handlers.len() != 1 {
            return false;
        }
        if handlers[0].markers.get(id) != Some(&true) {
            return false;
        }
        if is_shared(family)
            && observed
                .iter()
                .any(|state| state.markers.get(id) != Some(&true))
        {
            return false;
        }
    }
    true
}

/// Every delivery of one event across the instances.
fn deliveries_of<'a>(observed: &'a [StateReply], id: &str) -> Vec<(&'a StateReply, &'a Delivery)> {
    observed
        .iter()
        .flat_map(|state| {
            state
                .deliveries
                .iter()
                .filter(|delivery| delivery.id == id)
                .map(move |delivery| (state, delivery))
        })
        .collect()
}

/// The Kafka default partitioner's murmur2, as the Java client has it: a signed 32-bit value
/// (masked positive by the caller).
fn murmur2(data: &[u8]) -> i32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    let length = data.len() as u32;
    let mut value = SEED ^ length;
    let mut at = 0;
    while at + 4 <= data.len() {
        let mut word = u32::from_le_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]]);
        word = word.wrapping_mul(M);
        word ^= word >> 24;
        word = word.wrapping_mul(M);
        value = value.wrapping_mul(M);
        value ^= word;
        at += 4;
    }
    let extra = data.len() - at;
    if extra >= 3 {
        value ^= u32::from(data[at + 2]) << 16;
    }
    if extra >= 2 {
        value ^= u32::from(data[at + 1]) << 8;
    }
    if extra >= 1 {
        value ^= u32::from(data[at]);
        value = value.wrapping_mul(M);
    }
    value ^= value >> 13;
    value = value.wrapping_mul(M);
    value ^= value >> 15;
    value as i32
}

/// The RabbitMQ Streams clients' murmur3 x86_32 with seed 104729, unsigned.
fn murmur3(data: &[u8]) -> u32 {
    const SEED: u32 = 104_729;
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;
    let length = data.len() as u32;
    let mut value = SEED;
    let rounds = data.len() & !3;
    let mut at = 0;
    while at < rounds {
        let mut word = u32::from_le_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]]);
        word = word.wrapping_mul(C1);
        word = word.rotate_left(15);
        word = word.wrapping_mul(C2);
        value ^= word;
        value = value.rotate_left(13);
        value = value.wrapping_mul(5).wrapping_add(0xe654_6b64);
        at += 4;
    }
    let tail = data.len() & 3;
    if tail > 0 {
        let mut word = 0u32;
        if tail >= 3 {
            word ^= u32::from(data[rounds + 2]) << 16;
        }
        if tail >= 2 {
            word ^= u32::from(data[rounds + 1]) << 8;
        }
        word ^= u32::from(data[rounds]);
        word = word.wrapping_mul(C1);
        word = word.rotate_left(15);
        word = word.wrapping_mul(C2);
        value ^= word;
    }
    value ^= length;
    value ^= value >> 16;
    value = value.wrapping_mul(0x85eb_ca6b);
    value ^= value >> 13;
    value = value.wrapping_mul(0xc2b2_ae35);
    value ^= value >> 16;
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn murmur2_matches_the_java_clients_vectors() {
        assert_eq!(murmur2(b"21"), -973_932_308);
        assert_eq!(murmur2(b"foobar"), -790_332_482);
        assert_eq!(murmur2(b"a-little-bit-long-string"), -985_981_536);
        assert_eq!(murmur2(b"a-little-bit-longer-string"), -1_486_304_829);
        assert_eq!(
            murmur2(b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8"),
            -58_897_971
        );
    }

    #[test]
    fn kafka_partitions_match_the_pinned_vectors() {
        for (key, partition) in [
            ("order-1", 4),
            ("order-2", 3),
            ("order-42", 0),
            ("customer-7", 1),
            ("", 3),
        ] {
            assert_eq!(
                ((murmur2(key.as_bytes()) & 0x7fff_ffff) as usize) % 6,
                partition,
                "{key}"
            );
            assert_eq!(partition_of("kafka", key, 6), partition, "{key}");
        }
    }

    #[test]
    fn murmur3_matches_the_stream_clients_pinned_vectors() {
        for (key, hashed, partition) in [
            ("order-1", 0x3163_ba7a, 0),
            ("order-2", 0x4aa7_bf62, 2),
            ("customer-123", 0x6fab_e837, 5),
            ("order-7", 0x813d_1adb, 3),
            ("", 0xc675_7d56, 4),
        ] {
            assert_eq!(murmur3(key.as_bytes()), hashed, "{key}");
            assert_eq!(partition_of("rabbitmq", key, 6), partition, "{key}");
        }
    }

    #[test]
    fn every_family_has_a_key_on_every_partition() {
        for family in FAMILIES {
            for partitions in [2, 3] {
                let keys = partition_keys(family, "run42", partitions);
                assert_eq!(keys.len(), partitions);
                for (partition, key) in keys.iter().enumerate() {
                    assert_eq!(partition_of(family, key, partitions), partition, "{key}");
                }
            }
        }
    }

    #[test]
    fn each_level_names_the_languages_it_proves() {
        assert_eq!(languages_for(2), ["go", "python", "typescript"]);
        assert_eq!(languages_for(3), ["go", "python", "typescript"]);
        assert_eq!(languages_for(4), ["go", "python", "typescript"]);
        assert_eq!(languages_for(2).len(), 3);
        assert_eq!(languages_for(3).len(), 3);
        assert_eq!(languages_for(4).len(), 3);
        assert_eq!(FAMILIES.len() + SHARED.len(), 8);
        assert_eq!(FAMILIES.len() + SHARED.len() + L3_SCENARIOS, 21);
        assert_eq!(
            FAMILIES.len() + SHARED.len() + L4_CONTROL_SCENARIOS + SAGA_SCENARIOS,
            39
        );
    }

    #[test]
    fn names_carry_the_run() {
        assert_eq!(
            source_name("run42", "postgres"),
            "snodra.interop.run42.postgres"
        );
        assert_eq!(database_name("run42"), "snodra_interop_run42");
        assert_eq!(instance("go", "mongo"), "go-mongo");
        assert_eq!(subscription_name("kafka"), "store-interop.interop-kafka");
    }
}
