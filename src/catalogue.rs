//! What a hub with its schema catalogue on does with the contracts of a `Register`
//! (`Register.contracts`, `Register.event_contracts`), as snodra-server does it
//! (`src/service.rs` and `src/registry.rs`): the same checks, in the same order, with the same
//! statuses and messages.
//!
//! The fake hubs use it to judge every `Register`, and the checks use it to say precisely what a
//! library's declaration breaks. One difference, on purpose: with `require` false a type declared
//! without a contract is not refused, so a library that declares none fails `L1-CONTRACTS` alone
//! instead of every check (a hub with its catalogue on refuses it).

use std::collections::{HashMap, HashSet};
use std::fmt;

use serde_json::Value;
use tonic::Code;

use crate::proto::{ContractKind, Register};

/// The largest accepted schema document, in bytes (64 KiB).
pub const MAX_SCHEMA_BYTES: usize = 64 * 1024;
/// The deepest accepted nesting of a schema document.
pub const MAX_SCHEMA_DEPTH: usize = 100;

/// A command or query contract: the type and its payload and response versions (0 reads as 1).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub type_name: String,
    pub payload_version: u32,
    pub response_version: u32,
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (payload {}, response {})",
            self.type_name, self.payload_version, self.response_version
        )
    }
}

/// An event contract: the event type and its payload version (0 reads as 1).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct EventKey {
    pub type_name: String,
    pub payload_version: u32,
}

impl fmt::Display for EventKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "event {} (payload {})",
            self.type_name, self.payload_version
        )
    }
}

/// A contract of a `Register` that passed, with its schemas in canonical form.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contract {
    pub key: Key,
    pub payload: String,
    pub response: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub key: EventKey,
    pub payload: String,
}

/// What one accepted `Register` declared.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Declared {
    pub contracts: Vec<Contract>,
    pub events: Vec<Event>,
}

/// The contracts live on a hub: what every open session's latest `Register` declared.
#[derive(Clone, Debug, Default)]
pub struct Live {
    contracts: HashMap<Key, (String, String)>,
    events: HashMap<EventKey, String>,
}

impl Live {
    pub fn add(&mut self, declared: &Declared) {
        for c in &declared.contracts {
            self.contracts
                .entry(c.key.clone())
                .or_insert_with(|| (c.payload.clone(), c.response.clone()));
        }
        for e in &declared.events {
            self.events
                .entry(e.key.clone())
                .or_insert_with(|| e.payload.clone());
        }
    }
}

/// A refused `Register`: the status and the message the hub answers with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: Code,
    pub message: String,
}

impl Refusal {
    fn invalid(message: String) -> Self {
        Self {
            code: Code::InvalidArgument,
            message,
        }
    }
}

fn resolve(version: u32) -> u32 {
    version.max(1)
}

fn key_of(c: &crate::proto::MessageContract) -> Key {
    Key {
        type_name: c.r#type.clone(),
        payload_version: resolve(c.payload_version),
        response_version: resolve(c.response_version),
    }
}

fn event_key_of(e: &crate::proto::EventContract) -> EventKey {
    EventKey {
        type_name: e.r#type.clone(),
        payload_version: resolve(e.payload_version),
    }
}

/// Why a schema document was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaError {
    TooLarge,
    TooDeep,
    NotJson,
    NotAnObject,
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => write!(f, "schema document is larger than 64 KiB"),
            Self::TooDeep => write!(f, "schema document is nested deeper than 100 levels"),
            Self::NotJson => write!(f, "schema document is not valid JSON"),
            Self::NotAnObject => write!(f, "schema document's top level is not a JSON object"),
        }
    }
}

/// The canonical form of a schema document (keys sorted, no insignificant whitespace), or why it
/// is refused: more than 64 KiB, deeper than 100 levels, not JSON, not an object.
pub fn canonical_json(bytes: &[u8]) -> Result<String, SchemaError> {
    if bytes.len() > MAX_SCHEMA_BYTES {
        return Err(SchemaError::TooLarge);
    }
    if bracket_depth(bytes) > MAX_SCHEMA_DEPTH {
        return Err(SchemaError::TooDeep);
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_| SchemaError::NotJson)?;
    if !value.is_object() {
        return Err(SchemaError::NotAnObject);
    }
    let sorted = sort_value(value, 1)?;
    Ok(serde_json::to_string(&sorted).expect("a parsed JSON value always serialises"))
}

/// The deepest nesting of `{` and `[` outside strings, counted without parsing.
fn bracket_depth(bytes: &[u8]) -> usize {
    let (mut depth, mut deepest) = (0usize, 0usize);
    let (mut in_string, mut escaped) = (false, false);
    for &b in bytes {
        if in_string {
            match (escaped, b) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

fn sort_value(value: Value, depth: usize) -> Result<Value, SchemaError> {
    match value {
        Value::Object(map) => {
            if depth > MAX_SCHEMA_DEPTH {
                return Err(SchemaError::TooDeep);
            }
            let mut entries: Vec<(String, Value)> = map.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            let mut sorted = serde_json::Map::new();
            for (key, child) in entries {
                sorted.insert(key, sort_value(child, depth + 1)?);
            }
            Ok(Value::Object(sorted))
        }
        Value::Array(items) => {
            if depth > MAX_SCHEMA_DEPTH {
                return Err(SchemaError::TooDeep);
            }
            let mut sorted = Vec::with_capacity(items.len());
            for child in items {
                sorted.push(sort_value(child, depth + 1)?);
            }
            Ok(Value::Array(sorted))
        }
        other => Ok(other),
    }
}

/// Judges the contracts and event contracts of `reg`, in the order snodra-server does: kinds and
/// schemas first (`INVALID_ARGUMENT`), then the agreement with the type lists, one contract per
/// type, a contract for every listed type when `require` is set (`INVALID_ARGUMENT`), and last a
/// live contract or event with the same key and another schema (`FAILED_PRECONDITION`).
pub fn validate(reg: &Register, require: bool, live: &Live) -> Result<Declared, Refusal> {
    let mut contracts = Vec::with_capacity(reg.contracts.len());
    for c in &reg.contracts {
        let key = key_of(c);
        match c.kind() {
            ContractKind::Command | ContractKind::Query => {}
            ContractKind::Unspecified => {
                return Err(Refusal::invalid(format!(
                    "{key} has no kind: a contract is a command or a query"
                )));
            }
        }
        let payload = canonical_json(&c.payload_schema)
            .map_err(|e| Refusal::invalid(format!("{key}: {e}")))?;
        let response = canonical_json(&c.response_schema)
            .map_err(|e| Refusal::invalid(format!("{key}: {e}")))?;
        contracts.push((
            c,
            Contract {
                key,
                payload,
                response,
            },
        ));
    }
    let mut events = Vec::with_capacity(reg.event_contracts.len());
    for e in &reg.event_contracts {
        if e.r#type.is_empty() {
            return Err(Refusal::invalid(
                "event contract has no type: a consumer must name the event type it registers"
                    .into(),
            ));
        }
        let key = event_key_of(e);
        let payload = canonical_json(&e.payload_schema)
            .map_err(|err| Refusal::invalid(format!("{key}: {err}")))?;
        events.push(Event { key, payload });
    }

    // One contract per declared type, agreeing with its kind, shared and subscription lists.
    let mut declared: HashMap<&str, (ContractKind, bool, bool)> = HashMap::new();
    let lists = reg
        .command_types
        .iter()
        .map(|t| (t, ContractKind::Command, false))
        .chain(
            reg.query_types
                .iter()
                .map(|t| (t, ContractKind::Query, false)),
        )
        .chain(
            reg.shared_query_types
                .iter()
                .map(|t| (t, ContractKind::Query, true)),
        );
    let mut wanted: Vec<&String> = Vec::new();
    for (t, kind, shared) in lists {
        if declared
            .insert(
                t.as_str(),
                (kind, shared, reg.subscription_query_types.contains(t)),
            )
            .is_none()
        {
            wanted.push(t);
        }
    }
    let mut contracted: HashSet<&str> = HashSet::new();
    for (c, parsed) in &contracts {
        let Some(&(kind, shared, subscription)) = declared.get(c.r#type.as_str()) else {
            return Err(Refusal::invalid(format!(
                "{} names a type that is not declared as a command or query",
                parsed.key
            )));
        };
        if c.kind() != kind || c.shared != shared || c.subscription != subscription {
            return Err(Refusal::invalid(format!(
                "{} disagrees with its declared kind, shared or subscription flag",
                parsed.key
            )));
        }
        if !contracted.insert(c.r#type.as_str()) {
            return Err(Refusal::invalid(format!(
                "{} is declared more than once: a type has one contract",
                parsed.key
            )));
        }
    }
    if require {
        for t in &wanted {
            if !contracted.contains(t.as_str()) {
                return Err(Refusal::invalid(format!(
                    "type {t} is declared without a contract; this hub's catalogue requires one contract per handled type (upgrade the library or set SNODRA_SERVER_CATALOG=off)"
                )));
            }
        }
    }
    let contracts: Vec<Contract> = contracts.into_iter().map(|(_, c)| c).collect();
    for c in &contracts {
        if let Some((payload, response)) = live.contracts.get(&c.key)
            && (payload != &c.payload || response != &c.response)
        {
            return Err(conflict(&c.key));
        }
    }
    let mut seen: HashSet<&str> = HashSet::new();
    for e in &events {
        if !seen.insert(e.key.type_name.as_str()) {
            return Err(Refusal::invalid(format!(
                "{} is declared more than once: an event type has one contract",
                e.key
            )));
        }
        if let Some(payload) = live.events.get(&e.key)
            && payload != &e.payload
        {
            return Err(conflict(&e.key));
        }
    }
    Ok(Declared { contracts, events })
}

fn conflict(key: &dyn fmt::Display) -> Refusal {
    Refusal {
        code: Code::FailedPrecondition,
        message: format!(
            "{key} already has a live definition with a different schema; a changed schema needs a new version"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{EventContract, MessageContract};

    fn contract(t: &str, kind: ContractKind, schema: &str) -> MessageContract {
        MessageContract {
            r#type: t.into(),
            kind: kind as i32,
            payload_version: 1,
            response_version: 1,
            payload_schema: schema.as_bytes().to_vec(),
            response_schema: schema.as_bytes().to_vec(),
            ..MessageContract::default()
        }
    }

    fn register(contracts: Vec<MessageContract>) -> Register {
        Register {
            command_types: vec!["a.Do".into()],
            query_types: vec!["a.Ask".into()],
            contracts,
            ..Register::default()
        }
    }

    fn both() -> Vec<MessageContract> {
        vec![
            contract("a.Do", ContractKind::Command, "{}"),
            contract("a.Ask", ContractKind::Query, "{}"),
        ]
    }

    fn refused(reg: &Register, require: bool, live: &Live) -> Refusal {
        validate(reg, require, live).expect_err("a refusal")
    }

    #[test]
    fn a_complete_declaration_is_accepted_and_canonical() {
        let mut c = both();
        c[0].payload_schema = br#"{"b": 1, "a": [2, {"d": 1, "c": 2}]}"#.to_vec();
        let d = validate(&register(c), true, &Live::default()).unwrap();
        assert_eq!(d.contracts[0].payload, r#"{"a":[2,{"c":2,"d":1}],"b":1}"#);
    }

    #[test]
    fn what_the_hub_refuses_with_invalid_argument() {
        let live = Live::default();
        let mut reg = register(both());
        reg.contracts[0].kind = ContractKind::Unspecified as i32;
        let r = refused(&reg, true, &live);
        assert_eq!(r.code, Code::InvalidArgument);
        assert_eq!(
            r.message,
            "a.Do (payload 1, response 1) has no kind: a contract is a command or a query"
        );
        let mut reg = register(both());
        reg.contracts[1].payload_schema = vec![b'['; 101];
        assert_eq!(
            refused(&reg, true, &live).message,
            "a.Ask (payload 1, response 1): schema document is nested deeper than 100 levels"
        );
        let mut reg = register(both());
        reg.contracts[1].response_schema =
            format!("{{\"a\":\"{}\"}}", "x".repeat(MAX_SCHEMA_BYTES)).into_bytes();
        assert!(
            refused(&reg, true, &live)
                .message
                .ends_with("larger than 64 KiB")
        );
        let mut reg = register(both());
        reg.contracts[1].payload_schema = b"[1]".to_vec();
        assert!(
            refused(&reg, true, &live)
                .message
                .ends_with("not a JSON object")
        );
        let mut reg = register(both());
        reg.contracts[1].payload_schema = b"{".to_vec();
        assert!(
            refused(&reg, true, &live)
                .message
                .ends_with("not valid JSON")
        );
        let mut reg = register(both());
        reg.contracts
            .push(contract("a.Other", ContractKind::Command, "{}"));
        assert_eq!(
            refused(&reg, true, &live).message,
            "a.Other (payload 1, response 1) names a type that is not declared as a command or query"
        );
        let mut reg = register(both());
        reg.contracts[1].kind = ContractKind::Command as i32;
        assert_eq!(
            refused(&reg, true, &live).message,
            "a.Ask (payload 1, response 1) disagrees with its declared kind, shared or subscription flag"
        );
        let mut reg = register(both());
        reg.contracts[0].subscription = true;
        assert!(refused(&reg, true, &live).message.contains("disagrees"));
        let mut reg = register(both());
        reg.contracts
            .push(contract("a.Do", ContractKind::Command, "{}"));
        assert_eq!(
            refused(&reg, true, &live).message,
            "a.Do (payload 1, response 1) is declared more than once: a type has one contract"
        );
        let mut reg = register(both());
        reg.contracts.pop();
        assert_eq!(
            refused(&reg, true, &live).message,
            "type a.Ask is declared without a contract; this hub's catalogue requires one contract per handled type (upgrade the library or set SNODRA_SERVER_CATALOG=off)"
        );
        assert!(validate(&reg, false, &live).is_ok());
        let mut reg = register(both());
        reg.event_contracts.push(EventContract::default());
        assert!(
            refused(&reg, true, &live)
                .message
                .starts_with("event contract has no type")
        );
    }

    #[test]
    fn a_live_contract_with_another_schema_is_a_failed_precondition() {
        let mut live = Live::default();
        live.add(&validate(&register(both()), true, &Live::default()).unwrap());
        assert!(validate(&register(both()), true, &live).is_ok());
        let mut other = both();
        other[0].payload_schema = br#"{"type":"object"}"#.to_vec();
        let r = refused(&register(other.clone()), true, &live);
        assert_eq!(r.code, Code::FailedPrecondition);
        assert_eq!(
            r.message,
            "a.Do (payload 1, response 1) already has a live definition with a different schema; a changed schema needs a new version"
        );
        // Another version is another contract.
        other[0].payload_version = 2;
        assert!(validate(&register(other), true, &live).is_ok());
        // Key order and white space are not a difference.
        let mut same = both();
        same[0].payload_schema = b"{ }".to_vec();
        assert!(validate(&register(same), true, &live).is_ok());
    }

    #[test]
    fn event_contracts_are_one_per_type_and_conflict_like_contracts() {
        let event = |t: &str, schema: &str| EventContract {
            r#type: t.into(),
            payload_version: 0,
            payload_schema: schema.as_bytes().to_vec(),
            ..EventContract::default()
        };
        let mut reg = register(both());
        reg.event_contracts = vec![event("a.Happened", "{}")];
        let mut live = Live::default();
        live.add(&validate(&reg, true, &Live::default()).unwrap());
        reg.event_contracts = vec![event("a.Happened", r#"{"type":"object"}"#)];
        let r = refused(&reg, true, &live);
        assert_eq!(r.code, Code::FailedPrecondition);
        assert!(
            r.message
                .starts_with("event a.Happened (payload 1) already has")
        );
        reg.event_contracts = vec![event("a.Happened", "{}"), event("a.Happened", "{}")];
        assert_eq!(
            refused(&reg, true, &Live::default()).message,
            "event a.Happened (payload 1) is declared more than once: an event type has one contract"
        );
    }
}
