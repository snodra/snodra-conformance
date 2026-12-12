//! The cross-language saga scenarios: a saga started by one language is continued by the other
//! on the shared store, the dispatch lease excludes the other language's relay, a deadline
//! scheduled by one fires on the other, and a command given up in one language produces its local
//! notice in the other. The probe commands read the shared saga ports and the local notice
//! ledgers; every wait is a bounded poll.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use serde_json::{Value, json};
use snodra_conformance::peer::Peer;
use snodra_conformance::wire;

use crate::Res;
use crate::call;
use crate::command;
use crate::stores;

/// The saga type and association both languages register.
const SAGA_TYPE: &str = "interop-saga";
const SAGA_KEY: &str = "orderId";
/// The command that fails permanently, producing an INVALID notice.
const FAIL_TYPE: &str = "orders.interop.SagaFail";
/// The command whose handler holds the dispatch lease.
const SLOW_TYPE: &str = "orders.interop.SagaSlow";
/// The command the slow handler sends to the driver's probe service.
const SLOW_STARTED_TYPE: &str = "store.runner.SlowStarted";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SagaStateReply {
    instance: String,
    found: bool,
    #[serde(default)]
    saga_id: Option<String>,
    #[serde(default)]
    state: Option<Value>,
    #[serde(default)]
    version: i64,
    #[serde(default)]
    live: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SagaPublishReply {
    instance: String,
    published: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SagaDispatchReply {
    instance: String,
    pending: bool,
    #[serde(default)]
    #[serde(rename = "type")]
    entry_type: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SagaLeaseReply {
    instance: String,
    taken: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SagaReleaseReply {
    instance: String,
    released: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SagaNoticeReply {
    instance: String,
    language: String,
    ordinary: i64,
    published: i64,
}

/// How many fresh sagas a scenario that waits for one language in a role the relays, schedulers
/// or notice deliveries pick among themselves tries before it fails naming that role.
const ROLE_ATTEMPTS: u32 = 20;

/// Runs the saga scenarios and returns one detail line per scenario. Every pair of the Go and
/// Python run stays; with TypeScript in the run, it is also made to take each role explicitly:
/// starter and continuer, the relay holding the dispatch lease and the probe refused by it, the
/// deadline's scheduler and firer, and the language delivering a command-failure notice.
pub async fn run(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
) -> Res<Vec<String>> {
    let typescript = languages.iter().any(|language| language == "typescript");
    let mut lines = Vec::new();

    let mut continuations = vec![("postgres", "go", "python"), ("mongo", "python", "go")];
    if typescript {
        continuations.extend([
            ("postgres", "typescript", "go"),
            ("mongo", "python", "typescript"),
        ]);
    }
    for (family, starter, continuer) in continuations {
        let line = continuation(
            peer, keys, languages, run, partitions, family, starter, continuer,
        )
        .await?;
        lines.push(line);
    }

    let mut leases = vec![("postgres", "go", "python", None, None)];
    if typescript {
        leases.extend([
            ("mongo", "python", "typescript", Some("typescript"), None),
            ("postgres", "typescript", "go", None, Some("typescript")),
        ]);
    }
    for (family, starter, recorder, holder, prober) in leases {
        let line = dispatch_lease(
            peer, keys, languages, run, partitions, family, starter, recorder, holder, prober,
        )
        .await?;
        lines.push(line);
    }

    let mut deadlines = vec![("mongo", "go", None)];
    if typescript {
        deadlines.extend([
            ("mongo", "typescript", None),
            ("postgres", "python", Some("typescript")),
        ]);
    }
    for (family, scheduler, firer) in deadlines {
        let line = deadline(
            peer, keys, languages, run, partitions, family, scheduler, firer,
        )
        .await?;
        lines.push(line);
    }

    let mut notices = vec![("postgres", "go", "python", None)];
    if typescript {
        notices.push(("mongo", "python", "go", Some("typescript")));
    }
    for (family, starter, recorder, notifier) in notices {
        let line = command_failed(
            peer, keys, languages, run, partitions, family, starter, recorder, notifier,
        )
        .await?;
        lines.push(line);
    }

    Ok(lines)
}

/// A saga started on `starter`'s partition is continued by `continuer`'s instance: the state both
/// languages share records who started and who advanced it.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn continuation(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
    family: &str,
    starter: &str,
    continuer: &str,
) -> Res<String> {
    let (order, saga) = start_and_advance(
        peer,
        keys,
        languages,
        run,
        partitions,
        family,
        starter,
        continuer,
        "continue",
        &format!("continue-{continuer}"),
    )
    .await?;
    let state = saga
        .state
        .as_ref()
        .ok_or_else(|| format!("{family}: the saga has no state"))?;
    if text(state, "startedBy") != Some(starter)
        || text(state, "advancedBy") != Some(continuer)
        || number(state, "advances") != 1
        || saga.version != 1
        || saga.live != 1
    {
        return Err(format!(
            "{family}: the continuation is not exactly-once (live {}, version {}, advances {}): {state}",
            saga.live,
            saga.version,
            number(state, "advances")
        ));
    }
    Ok(format!(
        "{starter} started and {continuer} continued {SAGA_TYPE} {} on {family} exactly once (order {order}, advances {}, version {}, live {})",
        saga.saga_id.clone().unwrap_or_default(),
        number(state, "advances"),
        saga.version,
        saga.live
    ))
}

/// A slow command holds the dispatch lease: the probe of a language other than the holder can not
/// take it while the relay works, and can after the entry was sent.
///
/// `holder`, when given, is the language whose relay must hold the lease: fresh sagas are tried
/// until the relay that runs the slow handler is that language's. `prober`, when given, is the
/// language whose instance must see the pending entry and be refused: an attempt whose holder is
/// that language is retried on a fresh saga. Without it the prober is the first other language in
/// the run's order. A retried attempt's entry is released and sent before the next saga starts.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn dispatch_lease(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
    family: &str,
    starter: &str,
    recorder: &str,
    holder: Option<&str>,
    prober: Option<&str>,
) -> Res<String> {
    let attempts = if holder.is_some() || prober.is_some() {
        ROLE_ATTEMPTS
    } else {
        1
    };
    let mut last = String::from("no saga");
    for attempt in 0..attempts {
        let (order, saga) = start_and_advance(
            peer,
            keys,
            languages,
            run,
            partitions,
            family,
            starter,
            recorder,
            "lease",
            &format!("lease-{recorder}-{attempt}"),
        )
        .await?;
        let saga_id = saga
            .saga_id
            .clone()
            .ok_or_else(|| format!("{family}: the saga has no id"))?;
        let state = saga
            .state
            .as_ref()
            .ok_or_else(|| format!("{family}: the saga has no state"))?;
        if text(state, "slowRecordedBy") != Some(recorder) {
            return Err(format!(
                "{family}: the slow command was not recorded by {recorder}: {state}"
            ));
        }

        // The service handles SagaSlow itself and never routes it through the hub, so the instance
        // that runs the handler is the relay that holds the dispatch lease; its notification names
        // that language. The prober must be refused while the entry is pending. Answer the slow
        // handler's Send on every path: a failed wait, dispatch or lease call must not leave it
        // blocked (and the relay's lease held) during teardown. The success path answers true.
        let mut slow = SlowReply {
            peer,
            saga_id: saga_id.clone(),
            released: Vec::new(),
        };
        let (notice_id, noticed) =
            wait_notification(peer, &saga_id, Duration::from_secs(30)).await?;
        let held_by = noticed
            .get("language")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("{family}: the slow notification named no language: {noticed}"))?
            .to_string();
        if !languages.contains(&held_by) {
            return Err(format!(
                "{family}: the slow language {held_by} is not in {languages:?}"
            ));
        }
        let other = match prober {
            Some(prober) => prober.to_string(),
            None => languages
                .iter()
                .find(|language| **language != held_by)
                .ok_or_else(|| {
                    format!("{family}: no language other than {held_by} in {languages:?}")
                })?
                .clone(),
        };
        let other_instance = stores::instance(&other, family);
        if holder.is_some_and(|holder| holder != held_by) || other == held_by {
            // Not the roles this scenario proves: let the relay send the entry, so the lease is
            // free before the next saga, and try again.
            slow.release(&notice_id);
            wait_dispatch_sent(
                peer,
                keys,
                &other_instance,
                family,
                run,
                &saga_id,
                Duration::from_secs(30),
            )
            .await?;
            last = format!("{held_by}'s relay held the lease of {saga_id}");
            continue;
        }

        let dispatch = saga_dispatch(peer, keys, &other_instance, family, run, &saga_id).await?;
        if !dispatch.pending || dispatch.entry_type.as_deref() != Some(SLOW_TYPE) {
            return Err(format!(
                "{family}: the slow command is not {other}'s pending entry: {dispatch:?}"
            ));
        }
        let owner = format!("interop-probe-{run}-{saga_id}");
        let lease = saga_lease(
            peer,
            keys,
            &other_instance,
            family,
            run,
            &saga_id,
            &owner,
            now_ms() + 10_000,
        )
        .await?;
        if lease.taken {
            return Err(format!(
                "{family}: {other}'s probe took the dispatch lease while {held_by}'s relay held it"
            ));
        }
        // The slow handler is waiting for this answer; releasing it lets the command return, the
        // relay mark it sent and release the lease.
        slow.release(&notice_id);

        wait_dispatch_sent(
            peer,
            keys,
            &other_instance,
            family,
            run,
            &saga_id,
            Duration::from_secs(30),
        )
        .await?;
        let released = wait_lease_free(
            peer,
            keys,
            &other_instance,
            family,
            run,
            &saga_id,
            &owner,
            Duration::from_secs(15),
        )
        .await?;
        if !released {
            return Err(format!(
                "{family}: the dispatch lease was never free after the slow entry"
            ));
        }

        let notifications = peer
            .seen()
            .into_iter()
            .filter(|seen| {
                seen.r#type == SLOW_STARTED_TYPE
                    && wire::json(&seen.payload)
                        .get("sagaId")
                        .and_then(Value::as_str)
                        == Some(&saga_id)
            })
            .count();
        if notifications != 1 {
            return Err(format!(
                "{family}: the slow handler ran {notifications} times (expected once) for {saga_id}"
            ));
        }
        return Ok(format!(
            "the dispatch lease of {saga_id} on {family} was held by {held_by}'s relay while {other}'s probe was refused, and was free after the entry was sent (order {order})"
        ));
    }
    let role = match (holder, prober) {
        (Some(holder), _) => format!("{holder}'s relay holding the dispatch lease"),
        (None, Some(prober)) => format!("{prober}'s probe refused by another language's relay"),
        (None, None) => "the dispatch lease".to_string(),
    };
    Err(format!(
        "{family}: never observed {role} within {attempts} sagas ({last})"
    ))
}

/// A saga started on one language's partition schedules a deadline; the scenario shifts its due
/// time across a full scheduler period, so another language's poll is earlier for one of the
/// offsets. It still asserts the scheduling and firing languages explicitly: any language other
/// than the scheduler fires it, or exactly `firer` when given. Without a firer the due time sweeps
/// the period in 50 ms steps; with one, each attempt draws a fresh uniformly random offset in the
/// period, because a fixed sweep can alias with that firer's drifting scheduler (TypeScript's
/// re-arms after each poll) and miss it over many attempts.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn deadline(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
    family: &str,
    first: &str,
    firer: Option<&str>,
) -> Res<String> {
    if firer == Some(first) {
        return Err(format!(
            "{family}: the deadline scenario proves a firer other than its scheduler {first}"
        ));
    }
    let attempts: i64 = if firer.is_some() { 60 } else { 20 };
    let mut last = String::from("no saga");
    for attempt in 0..attempts {
        // Keep the scheduling language fixed and shift the due time across a full scheduler
        // period: the scheduler that wins is the one whose next poll is earlier, and with two
        // phases one side of the period belongs to the other language.
        let starter = first;
        let delay_ms = match firer {
            Some(_) => 1100 + (uuid::Uuid::new_v4().as_u128() % 1_001) as i64,
            None => 1100 + attempt * 50,
        };
        let owners = saga_owners(peer, keys, languages, family, run, partitions).await?;
        let start_partition = partition_of_language(&owners, starter)?;
        let start_key = stores::key_on_partition(
            family,
            run,
            partitions,
            &start_partition,
            &format!("saga-deadline-{starter}-{attempt}"),
        )?;
        let order = format!("saga-{run}-{family}-deadline-{starter}-{attempt}");
        let start_id = format!("saga-start-{run}-{family}-deadline-{starter}-{attempt}");
        publish(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &start_id,
            &start_key,
            "started",
            &order,
            "deadline",
            delay_ms,
        )
        .await?;
        let state = wait_saga(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &order,
            Duration::from_secs(15),
            |state| text(state, "startedBy") == Some(starter),
        )
        .await?;
        if text(&state, "startedBy") != Some(starter) {
            last = format!("started by {:?}", text(&state, "startedBy"));
            continue;
        }
        let fired = wait_saga(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &order,
            Duration::from_secs(20),
            |state| flag(state, "deadlineFired"),
        )
        .await?;
        let fired_by = text(&fired, "deadlineFiredBy").unwrap_or_default();
        if !languages.iter().any(|language| language == fired_by) {
            return Err(format!(
                "{family}: the deadline fired in the unknown language {fired_by:?}: {fired}"
            ));
        }
        if text(&fired, "startedBy") != Some(starter)
            || text(&fired, "deadlineScheduledBy") != Some(starter)
        {
            return Err(format!(
                "{family}: the deadline state lost the starter/scheduler: {fired}"
            ));
        }
        if fired_by != starter && firer.is_none_or(|firer| firer == fired_by) {
            return Ok(format!(
                "a deadline scheduled by {starter} in {order} on {family} fired in {fired_by} (scheduled by {})",
                text(&fired, "deadlineScheduledBy").unwrap_or_default()
            ));
        }
        last = format!("fired by {fired_by}");
    }
    let role = match firer {
        Some(firer) => format!("in {firer}"),
        None => format!("in a language other than its scheduler {first}"),
    };
    Err(format!(
        "{family}: no deadline scheduled by {first} fired {role} within {attempts} due times ({last})"
    ))
}

/// A command recorded by `recorder` fails permanently; the scenario retries fresh sagas until the
/// notice is delivered by another language (exactly `notifier` when given), locally, and asserts
/// the notice's fields and the absence of an event-store delivery in every language.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn command_failed(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
    family: &str,
    starter: &str,
    recorder: &str,
    notifier: Option<&str>,
) -> Res<String> {
    if notifier == Some(recorder) {
        return Err(format!(
            "{family}: the notice scenario proves a language other than the recorder {recorder}"
        ));
    }
    let attempts = if notifier.is_some() { ROLE_ATTEMPTS } else { 6 };
    let mut last = String::from("no notice");
    for attempt in 0..attempts {
        let (order, saga) = start_and_advance(
            peer,
            keys,
            languages,
            run,
            partitions,
            family,
            starter,
            recorder,
            "notice",
            &format!("notice-{recorder}-{attempt}"),
        )
        .await?;
        let saga_id = saga
            .saga_id
            .clone()
            .ok_or_else(|| format!("{family}: the saga has no id"))?;
        let state = wait_saga(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &order,
            Duration::from_secs(30),
            |state| number(state, "notices") >= 1,
        )
        .await?;
        let notice_by = text(&state, "noticeBy").unwrap_or_default();
        if notice_by == recorder {
            last = format!("notice by {notice_by}, the recording language");
            continue;
        }
        if notifier.is_some_and(|notifier| notifier != notice_by) {
            last = format!("notice by {notice_by}");
            continue;
        }
        let reason = text(&state, "noticeReason").unwrap_or_default();
        let command_type = text(&state, "noticeCommandType").unwrap_or_default();
        let key = text(&state, "noticeKey").unwrap_or_default();
        if reason != "INVALID"
            || command_type != FAIL_TYPE
            || !key.starts_with(&format!("{saga_id}:"))
            || number(&state, "notices") != 1
        {
            return Err(format!(
                "{family}: the notice is not exactly one INVALID of {FAIL_TYPE}: {state}"
            ));
        }
        let mut ledgers = Vec::with_capacity(languages.len());
        for language in languages {
            ledgers.push(
                saga_notice(
                    peer,
                    keys,
                    &stores::instance(language, family),
                    family,
                    run,
                    &saga_id,
                )
                .await?,
            );
        }
        let ordinary: i64 = ledgers.iter().map(|ledger| ledger.ordinary).sum();
        let published: i64 = ledgers.iter().map(|ledger| ledger.published).sum();
        if ordinary != 1 {
            return Err(format!(
                "{family}: the local notice ran {ordinary} ordinary handlers (expected one): {ledgers:?}"
            ));
        }
        let delivered = ledgers
            .iter()
            .find(|ledger| ledger.ordinary == 1)
            .ok_or_else(|| format!("{family}: no ledger ran the notice once: {ledgers:?}"))?;
        if delivered.language.as_str() != notice_by || published != 0 {
            return Err(format!(
                "{family}: the notice was not local to {notice_by} ({ledgers:?})"
            ));
        }
        return Ok(format!(
            "{recorder} recorded a failing command in saga {saga_id} and {notice_by} delivered its local INVALID notice on {family} (ordinary handler once, no event-store publication)"
        ));
    }
    let role = match notifier {
        Some(notifier) => format!("by {notifier}"),
        None => format!("by a language other than {recorder}"),
    };
    Err(format!(
        "{family}: no notice of a command recorded by {recorder} was delivered {role} within {attempts} sagas ({last})"
    ))
}

/// Starts a saga on `starter`'s partition and continues it on `advancer`'s, retrying fresh sagas
/// whose events landed elsewhere. Returns the order, the state and the owners.
#[allow(clippy::too_many_arguments)] // the scenario's inputs, all named at the call site
async fn start_and_advance(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    run: &str,
    partitions: usize,
    family: &str,
    starter: &str,
    advancer: &str,
    mode: &str,
    salt: &str,
) -> Res<(String, SagaStateReply)> {
    let mut last = String::from("no events");
    for attempt in 0..3 {
        let owners = saga_owners(peer, keys, languages, family, run, partitions).await?;
        let start_partition = partition_of_language(&owners, starter)?;
        let advance_partition = partition_of_language(&owners, advancer)?;
        let start_key = stores::key_on_partition(
            family,
            run,
            partitions,
            &start_partition,
            &format!("saga-start-{starter}-{salt}-{attempt}"),
        )?;
        let advance_key = stores::key_on_partition(
            family,
            run,
            partitions,
            &advance_partition,
            &format!("saga-advance-{advancer}-{salt}-{attempt}"),
        )?;
        let order = format!("saga-{run}-{family}-{starter}-{salt}-{attempt}");
        let start_id = format!("saga-start-{run}-{family}-{starter}-{salt}-{attempt}");
        publish(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &start_id,
            &start_key,
            "started",
            &order,
            mode,
            0,
        )
        .await?;
        let state = wait_saga(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &order,
            Duration::from_secs(15),
            |_| true,
        )
        .await?;
        if text(&state, "startedBy") != Some(starter) {
            last = format!("started by {:?}", text(&state, "startedBy"));
            continue;
        }
        let reply = saga_state(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &order,
        )
        .await?
        .ok_or_else(|| format!("{family}: the saga of {order} disappeared after the start"))?;
        if reply.live != 1 || reply.version != 0 {
            return Err(format!(
                "{family}: the start of {order} is not exactly-once (live {}, version {}): {reply:?}",
                reply.live, reply.version
            ));
        }
        let advance_id = format!("saga-advance-{run}-{family}-{advancer}-{salt}-{attempt}");
        publish(
            peer,
            keys,
            &stores::instance(advancer, family),
            family,
            run,
            &advance_id,
            &advance_key,
            "advanced",
            &order,
            mode,
            0,
        )
        .await?;
        let state = wait_saga(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &order,
            Duration::from_secs(15),
            |state| number(state, "advances") >= 1,
        )
        .await?;
        if text(&state, "advancedBy") != Some(advancer) {
            last = format!("advanced by {:?}", text(&state, "advancedBy"));
            continue;
        }
        let reply = saga_state(
            peer,
            keys,
            &stores::instance(starter, family),
            family,
            run,
            &order,
        )
        .await?
        .ok_or_else(|| format!("{family}: the saga of {order} disappeared after the advance"))?;
        return Ok((order, reply));
    }
    Err(format!(
        "{family}: {starter} never started and {advancer} never continued a saga in 3 attempts ({last})"
    ))
}

/// Which language runs the saga stage of each partition of `family`. The saga stage runs in each
/// probe's `default` processor, a consumer group of its own: its partitions need not follow the
/// `interop-<family>` processor's, whose group a reset makes every instance leave and rejoin. A
/// fresh saga is started on each partition and the state names the language that started it.
async fn saga_owners(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    languages: &[String],
    family: &str,
    run: &str,
    partitions: usize,
) -> Res<BTreeMap<String, String>> {
    let probe = uuid::Uuid::new_v4().simple().to_string();
    let publisher = stores::instance(&languages[0], family);
    let mut owners = BTreeMap::new();
    for partition in 0..partitions {
        let partition = partition.to_string();
        let key = stores::key_on_partition(
            family,
            run,
            partitions,
            &partition,
            &format!("saga-owner-{probe}"),
        )?;
        let order = format!("saga-{run}-{family}-owner-{probe}-{partition}");
        let id = format!("saga-start-{run}-{family}-owner-{probe}-{partition}");
        publish(
            peer, keys, &publisher, family, run, &id, &key, "started", &order, "continue", 0,
        )
        .await?;
        let state = wait_saga(
            peer,
            keys,
            &publisher,
            family,
            run,
            &order,
            Duration::from_secs(15),
            |state| text(state, "startedBy").is_some_and(|by| !by.is_empty()),
        )
        .await
        .map_err(|e| {
            format!("{family}: no language ran the saga stage of partition {partition}: {e}")
        })?;
        owners.insert(
            partition,
            text(&state, "startedBy").unwrap_or_default().to_string(),
        );
    }
    Ok(owners)
}

fn partition_of_language(owners: &BTreeMap<String, String>, language: &str) -> Res<String> {
    owners
        .iter()
        .find(|(_, owner)| owner.as_str() == language)
        .map(|(partition, _)| partition.clone())
        .ok_or_else(|| format!("{language} runs the saga stage of no partition: {owners:?}"))
}

#[allow(clippy::too_many_arguments)]
async fn publish(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    id: &str,
    key: &str,
    kind: &str,
    order: &str,
    mode: &str,
    delay_ms: i64,
) -> Res<()> {
    let routing = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.SagaPublish",
            Some(routing),
            json!({
                "family": family, "run": run, "id": id, "key": key,
                "kind": kind, "orderId": order, "mode": mode, "deadlineDelayMs": delay_ms,
            }),
        ),
    )
    .await?;
    let reply: SagaPublishReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: SagaPublish answered something else: {e}"))?;
    if reply.instance != instance || reply.published != id {
        return Err(format!(
            "{instance}: SagaPublish did not publish {id}: {reply:?}"
        ));
    }
    Ok(())
}

async fn saga_state(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    order: &str,
) -> Res<Option<SagaStateReply>> {
    let routing = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.SagaState",
            Some(routing),
            json!({
                "family": family, "run": run, "type": SAGA_TYPE,
                "key": SAGA_KEY, "value": order, "sagaId": "",
            }),
        ),
    )
    .await?;
    let reply: SagaStateReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: SagaState answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "SagaState for {instance} reached {}: the membership moved",
            reply.instance
        ));
    }
    Ok(reply.found.then_some(reply))
}

#[allow(clippy::too_many_arguments)]
async fn wait_saga(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    order: &str,
    limit: Duration,
    ok: impl Fn(&Value) -> bool,
) -> Res<Value> {
    let deadline = tokio::time::Instant::now() + limit;
    let mut last = String::from("no saga");
    loop {
        if let Some(reply) = saga_state(peer, keys, instance, family, run, order).await? {
            if let Some(state) = &reply.state
                && ok(state)
            {
                return Ok(state.clone());
            }
            last = format!("state {:?}", reply.state);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{family}: the saga of {order} did not reach the expected state within {limit:?} ({last})"
            ));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn saga_dispatch(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    saga_id: &str,
) -> Res<SagaDispatchReply> {
    let routing = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.SagaDispatch",
            Some(routing),
            json!({"family": family, "run": run, "sagaId": saga_id}),
        ),
    )
    .await?;
    let reply: SagaDispatchReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: SagaDispatch answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "SagaDispatch for {instance} reached {}",
            reply.instance
        ));
    }
    Ok(reply)
}

async fn wait_dispatch_sent(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    saga_id: &str,
    limit: Duration,
) -> Res<()> {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let dispatch = saga_dispatch(peer, keys, instance, family, run, saga_id).await?;
        if !dispatch.pending {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{family}: {saga_id} still has a pending entry {dispatch:?} after {limit:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn saga_lease(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    saga_id: &str,
    owner: &str,
    until_ms: i64,
) -> Res<SagaLeaseReply> {
    let routing = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.SagaLease",
            Some(routing),
            json!({
                "family": family, "run": run, "sagaId": saga_id,
                "owner": owner, "untilMs": until_ms,
            }),
        ),
    )
    .await?;
    let reply: SagaLeaseReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: SagaLease answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "SagaLease for {instance} reached {}",
            reply.instance
        ));
    }
    Ok(reply)
}

async fn saga_release(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    saga_id: &str,
    owner: &str,
) -> Res<()> {
    let routing = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.SagaRelease",
            Some(routing),
            json!({"family": family, "run": run, "sagaId": saga_id, "owner": owner}),
        ),
    )
    .await?;
    let reply: SagaReleaseReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: SagaRelease answered something else: {e}"))?;
    if reply.instance != instance || !reply.released {
        return Err(format!(
            "{instance}: SagaRelease did not release: {reply:?}"
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn wait_lease_free(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    saga_id: &str,
    owner: &str,
    limit: Duration,
) -> Res<bool> {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let lease = saga_lease(
            peer,
            keys,
            instance,
            family,
            run,
            saga_id,
            owner,
            now_ms() + 10_000,
        )
        .await?;
        if lease.taken {
            saga_release(peer, keys, instance, family, run, saga_id, owner).await?;
            return Ok(true);
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_notification(peer: &Peer, saga_id: &str, limit: Duration) -> Res<(String, Value)> {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        for seen in peer.seen() {
            if seen.r#type == SLOW_STARTED_TYPE {
                let value = wire::json(&seen.payload);
                if value.get("sagaId").and_then(Value::as_str) == Some(saga_id) {
                    return Ok((seen.id.clone(), value));
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "no slow-command notification for {saga_id} within {limit:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn saga_notice(
    peer: &Peer,
    keys: &BTreeMap<String, String>,
    instance: &str,
    family: &str,
    run: &str,
    saga_id: &str,
) -> Res<SagaNoticeReply> {
    let routing = keys
        .get(instance)
        .ok_or_else(|| format!("no routing key for {instance}"))?;
    let reply = call(
        peer,
        command(
            "orders.interop.SagaNotice",
            Some(routing),
            json!({"family": family, "run": run, "sagaId": saga_id}),
        ),
    )
    .await?;
    let reply: SagaNoticeReply = serde_json::from_value(reply)
        .map_err(|e| format!("{instance}: SagaNotice answered something else: {e}"))?;
    if reply.instance != instance {
        return Err(format!(
            "SagaNotice for {instance} reached {}",
            reply.instance
        ));
    }
    Ok(reply)
}

/// Answers the slow command's `SlowStarted` send exactly once: `release` on the success path, and
/// a false answer from `Drop` if the scenario fails while the probe is still waiting.
struct SlowReply<'a> {
    peer: &'a Peer,
    saga_id: String,
    released: Vec<String>,
}

impl SlowReply<'_> {
    fn release(&mut self, request_id: &str) {
        self.peer.answer(request_id, &json!({"released": true}));
        self.released.push(request_id.to_string());
    }
}

impl Drop for SlowReply<'_> {
    fn drop(&mut self) {
        for seen in self.peer.seen() {
            if seen.r#type != SLOW_STARTED_TYPE {
                continue;
            }
            let value = wire::json(&seen.payload);
            if value.get("sagaId").and_then(Value::as_str) == Some(&self.saga_id)
                && !self.released.iter().any(|id| id == &seen.id)
            {
                self.peer.answer(&seen.id, &json!({"released": false}));
            }
        }
    }
}

fn text<'a>(state: &'a Value, name: &str) -> Option<&'a str> {
    state.get(name).and_then(Value::as_str)
}

fn number(state: &Value, name: &str) -> i64 {
    state.get(name).and_then(Value::as_i64).unwrap_or(0)
}

fn flag(state: &Value, name: &str) -> bool {
    state.get(name).and_then(Value::as_bool).unwrap_or(false)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
