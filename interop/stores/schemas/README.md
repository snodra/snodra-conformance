# The store probes' shared schemas

The Go and the Python `store-interop` probe serve the same commands (`orders.interop.*`) as one service,
`store-interop`, on one hub with its schema catalogue on. A hub refuses a second schema at the same version of a
live contract, and each library generates its own document for a type (a Go string is `{"type":"string"}`, a Python
`str | None` is nullable), so both probes declare these files instead, byte for byte, as the schema overrides of their
commands: `examples/store-interop/schemas/` in `snodra-messaging-go` and in `snodra-messaging-python` hold the same 30
files, and each probe's own test checks its `Register` against them.

| File | Document |
|---|---|
| `orders.interop.<Command>.v1.schema.json` | the payload of the command, titled with the command |
| `orders.interop.<Command>.Response.v1.schema.json` | its response, titled `<command>.Response` |

The probes' replies have no message-type name, so every command is at (payload 1, response 1) with a `.Response`
document. A document accepts what both probes send: where the two languages disagree, a field is optional or nullable
(`ControlReply.pausedBy`, `SagaState.state`, `State.database` and the other fields one language always writes and the
other may omit), and a field one language never reads is not required. The documents are hand-maintained: after a
change to a probe's message, edit the file here and copy it to both libraries (their tests fail until the three agree).
The events (`orders.OrderPlaced`, `orders.interop.SagaStarted`, `orders.interop.SagaAdvanced`) generate the same
documents in both languages and need no file.
