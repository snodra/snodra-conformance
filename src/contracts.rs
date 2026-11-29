//! The message contracts the runner's own instances declare (`Register.contracts`), so they
//! register on a hub with its schema catalogue on.
//!
//! The documents of the `conformance.*` types are the shared schemas of `contract/overrides/`
//! (embedded in the binary, generated from `contract/*.json` by `scripts/gen-overrides.sh`): a
//! type's payload is `<type>.v<payload version>.schema.json`, its response `<type>.Response.v1.schema.json`,
//! or, for a reply that is a message type of its own (`x-snodra.responseType`), that type's file at
//! the response version. They are declared as written, byte for byte, with `schema_override` set:
//! every conformance service declares these exact documents. A type the files do not name (the
//! interoperability harness's own, a test's) is declared as any JSON value, at version 1.

use serde_json::{Map, Value, json};

use crate::proto::{ContractKind, MessageContract};

const DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";

macro_rules! files {
    ($($t:literal),* $(,)?) => {
        &[$(($t, include_str!(concat!("../contract/", $t, ".json")))),*]
    };
}

macro_rules! overrides {
    ($($f:literal),* $(,)?) => {
        &[$(($f, include_str!(concat!("../contract/overrides/", $f)))),*]
    };
}

/// The shared schemas of `contract/overrides/`: file name and text.
pub const OVERRIDES: &[(&str, &str)] = overrides![
    "conformance.Done.Response.v1.schema.json",
    "conformance.Done.v1.schema.json",
    "conformance.Echo.Response.v1.schema.json",
    "conformance.Echo.v1.schema.json",
    "conformance.EchoQuery.Response.v1.schema.json",
    "conformance.EchoQuery.v1.schema.json",
    "conformance.Emit.Response.v1.schema.json",
    "conformance.Emit.v1.schema.json",
    "conformance.Fail.Response.v1.schema.json",
    "conformance.Fail.v1.schema.json",
    "conformance.Guarded.Response.v1.schema.json",
    "conformance.Guarded.v1.schema.json",
    "conformance.Outcome.Response.v1.schema.json",
    "conformance.Outcome.v1.schema.json",
    "conformance.Relay.Response.v1.schema.json",
    "conformance.Relay.v1.schema.json",
    "conformance.Send.Response.v1.schema.json",
    "conformance.Send.v1.schema.json",
    "conformance.SharedQuery.Response.v1.schema.json",
    "conformance.SharedQuery.v1.schema.json",
    "conformance.Sleep.Response.v1.schema.json",
    "conformance.Sleep.v1.schema.json",
    "conformance.SleepQuery.Response.v1.schema.json",
    "conformance.SleepQuery.v1.schema.json",
    "conformance.Stream.Response.v1.schema.json",
    "conformance.Stream.v1.schema.json",
    "conformance.Strict.Response.v1.schema.json",
    "conformance.Strict.v1.schema.json",
    "conformance.Versioned.v2.schema.json",
    "conformance.VersionedAnswer.v3.schema.json",
    "conformance.View.Response.v1.schema.json",
    "conformance.View.v1.schema.json",
    "conformance.Watch.Response.v1.schema.json",
    "conformance.Watch.v1.schema.json",
    "conformance.runner.Probe.Response.v1.schema.json",
    "conformance.runner.Probe.v1.schema.json",
    "conformance.runner.ProbeQuery.Response.v1.schema.json",
    "conformance.runner.ProbeQuery.v1.schema.json",
    "conformance.runner.ProbeStream.Response.v1.schema.json",
    "conformance.runner.ProbeStream.v1.schema.json",
    "conformance.runner.ProbeWatch.Response.v1.schema.json",
    "conformance.runner.ProbeWatch.v1.schema.json",
];

/// The schema files of `contract/`: type name and text.
pub const FILES: &[(&str, &str)] = files![
    "conformance.Done",
    "conformance.Echo",
    "conformance.EchoQuery",
    "conformance.Emit",
    "conformance.Fail",
    "conformance.Guarded",
    "conformance.Outcome",
    "conformance.Relay",
    "conformance.Send",
    "conformance.SharedQuery",
    "conformance.Sleep",
    "conformance.SleepQuery",
    "conformance.Stream",
    "conformance.Strict",
    "conformance.Versioned",
    "conformance.View",
    "conformance.Watch",
    "conformance.runner.Missing",
    "conformance.runner.Probe",
    "conformance.runner.ProbeQuery",
    "conformance.runner.ProbeStream",
    "conformance.runner.ProbeWatch",
];

fn file(type_name: &str) -> Option<Value> {
    FILES
        .iter()
        .find(|(t, _)| *t == type_name)
        .map(|(_, text)| serde_json::from_str(text).expect("contract/ holds valid JSON"))
}

/// `{"$schema", "title"}` and the keys of `body` (an object, or nothing for a bare any-JSON).
fn document(title: &str, body: Option<&Value>) -> Value {
    let mut doc = Map::new();
    doc.insert("$schema".into(), json!(DIALECT));
    doc.insert("title".into(), json!(title));
    if let Some(Value::Object(body)) = body {
        for (k, v) in body {
            doc.insert(k.clone(), v.clone());
        }
    }
    Value::Object(doc)
}

fn shared_file(name: &str) -> &'static str {
    OVERRIDES
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, text)| *text)
        .unwrap_or_else(|| {
            panic!("contract/overrides/{name} is missing: run scripts/gen-overrides.sh")
        })
}

/// The shared schemas of a conformance type, as the files of `contract/overrides/` hold them.
pub struct Shared {
    pub payload_file: String,
    pub payload: &'static str,
    pub response_file: String,
    pub response: &'static str,
    pub payload_version: u32,
    pub response_version: u32,
}

/// The shared schemas of a conformance type. `None` for a type with no file.
pub fn shared_schemas(type_name: &str) -> Option<Shared> {
    let spec = file(type_name)?;
    let x = &spec["x-snodra"];
    if x["servedBy"] == "nobody" {
        return None;
    }
    let version = |key: &str| x[key].as_u64().unwrap_or(1) as u32;
    let (pv, rv) = (version("payloadVersion"), version("responseVersion"));
    let payload_file = format!("{type_name}.v{pv}.schema.json");
    let response_file = match x["responseType"].as_str() {
        Some(reply) => format!("{reply}.v{rv}.schema.json"),
        None => format!("{type_name}.Response.v1.schema.json"),
    };
    Some(Shared {
        payload: shared_file(&payload_file),
        response: shared_file(&response_file),
        payload_file,
        response_file,
        payload_version: pv,
        response_version: rv,
    })
}

/// The contract of `type_name` for a type of this kind, with the shared schemas of its files when
/// there are some (`schema_override` is then true: the documents are checked in), else any JSON
/// value at version 1.
pub fn contract(
    type_name: &str,
    kind: ContractKind,
    shared: bool,
    subscription: bool,
) -> MessageContract {
    let Some(files) = shared_schemas(type_name) else {
        return any_json(type_name, kind, shared, subscription, 1, 1);
    };
    MessageContract {
        r#type: type_name.to_string(),
        kind: kind as i32,
        shared,
        subscription,
        payload_version: files.payload_version,
        response_version: files.response_version,
        payload_schema: files.payload.as_bytes().to_vec(),
        response_schema: files.response.as_bytes().to_vec(),
        schema_override: true,
    }
}

/// A contract whose payload and response are any JSON value, the documents a library generates
/// for such a type: `{"$schema", "title"}`.
pub fn any_json(
    type_name: &str,
    kind: ContractKind,
    shared: bool,
    subscription: bool,
    payload_version: u32,
    response_version: u32,
) -> MessageContract {
    MessageContract {
        r#type: type_name.to_string(),
        kind: kind as i32,
        shared,
        subscription,
        payload_version,
        response_version,
        payload_schema: serde_json::to_vec(&document(type_name, None)).unwrap(),
        response_schema: serde_json::to_vec(&document(&format!("{type_name}.Response"), None))
            .unwrap(),
        schema_override: false,
    }
}

/// One contract for each type of the lists, as a library declares them.
pub fn for_types(
    commands: &[String],
    queries: &[String],
    shared: &[String],
    subscriptions: &[String],
) -> Vec<MessageContract> {
    let mut out = Vec::new();
    for t in commands {
        out.push(contract(t, ContractKind::Command, false, false));
    }
    for t in queries {
        out.push(contract(
            t,
            ContractKind::Query,
            false,
            subscriptions.contains(t),
        ));
    }
    for t in shared {
        out.push(contract(
            t,
            ContractKind::Query,
            true,
            subscriptions.contains(t),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalogue::{Live, validate};
    use crate::proto::Register;

    #[test]
    fn every_schema_file_makes_a_contract_the_hub_accepts() {
        for (type_name, text) in FILES {
            let spec: Value = serde_json::from_str(text).unwrap();
            let x = &spec["x-snodra"];
            let kind = if x["kind"] == "command" {
                ContractKind::Command
            } else {
                ContractKind::Query
            };
            let shared = x["registeredIn"] == "shared_query_types";
            let subscription = x["mode"] == "subscription";
            let c = contract(type_name, kind, shared, subscription);
            let mut reg = Register::default();
            match (kind, shared) {
                (ContractKind::Command, _) => reg.command_types.push(type_name.to_string()),
                (_, true) => reg.shared_query_types.push(type_name.to_string()),
                _ => reg.query_types.push(type_name.to_string()),
            }
            if subscription {
                reg.subscription_query_types.push(type_name.to_string());
            }
            reg.contracts.push(c);
            validate(&reg, true, &Live::default()).unwrap_or_else(|e| {
                panic!("{type_name}: {}", e.message);
            });
        }
    }

    #[test]
    fn the_runners_types_carry_their_files_and_the_rest_any_json() {
        let probe = contract(
            "conformance.runner.Probe",
            ContractKind::Command,
            false,
            false,
        );
        let payload: Value = serde_json::from_slice(&probe.payload_schema).unwrap();
        assert_eq!(payload["title"], "conformance.runner.Probe");
        assert!(payload["properties"]["hubError"].is_object());
        assert!(probe.schema_override);
        let other = contract("store.runner.Probe", ContractKind::Command, false, false);
        let doc: Value = serde_json::from_slice(&other.response_schema).unwrap();
        assert_eq!(
            doc,
            json!({ "$schema": DIALECT, "title": "store.runner.Probe.Response" })
        );
        assert!(!other.schema_override);
        let versioned = contract("conformance.Versioned", ContractKind::Command, false, false);
        assert_eq!(
            (versioned.payload_version, versioned.response_version),
            (2, 3)
        );
    }
}
