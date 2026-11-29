//! The message contracts the runner's own instances declare (`Register.contracts`), so they
//! register on a hub with its schema catalogue on.
//!
//! The documents of the `conformance.*` types are the schemas of `contract/` (embedded in the
//! binary): a type's payload is `$defs.payload`, its response `$defs.answer` (a streaming query:
//! `$defs.item`; a subscription: `$defs.initial` and `$defs.update` together). A type the files do
//! not name (the interoperability harness's own, a test's) is declared as any JSON value, at
//! version 1.

use serde_json::{Map, Value, json};

use crate::proto::{ContractKind, MessageContract};

const DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";

macro_rules! files {
    ($($t:literal),* $(,)?) => {
        &[$(($t, include_str!(concat!("../contract/", $t, ".json")))),*]
    };
}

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

/// The payload and the response documents of a type that has a schema file.
fn documents(type_name: &str, spec: &Value) -> (Value, Value) {
    let defs = &spec["$defs"];
    let title = format!("{type_name}.Response");
    let payload = document(type_name, defs.get("payload"));
    let response = if defs.get("initial").is_some() {
        let mut doc = document(&title, None);
        doc["type"] = json!("object");
        doc["$defs"] = json!({ "initial": defs["initial"], "update": defs["update"] });
        doc
    } else {
        document(&title, defs.get("answer").or_else(|| defs.get("item")))
    };
    (payload, response)
}

/// The contract of `type_name` for a type of this kind, with the documents of its schema file when
/// there is one (`schema_override` is then true: the documents are checked in), else any JSON
/// value at version 1.
pub fn contract(
    type_name: &str,
    kind: ContractKind,
    shared: bool,
    subscription: bool,
) -> MessageContract {
    let Some(spec) = file(type_name) else {
        return any_json(type_name, kind, shared, subscription, 1, 1);
    };
    let (payload, response) = documents(type_name, &spec);
    let version = |key: &str| spec["x-snodra"][key].as_u64().unwrap_or(1) as u32;
    MessageContract {
        r#type: type_name.to_string(),
        kind: kind as i32,
        shared,
        subscription,
        payload_version: version("payloadVersion"),
        response_version: version("responseVersion"),
        payload_schema: serde_json::to_vec(&payload).unwrap(),
        response_schema: serde_json::to_vec(&response).unwrap(),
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
