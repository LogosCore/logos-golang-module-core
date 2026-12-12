# Changelog

## v0.5.3

- Requires `logos-golang-protocol` v0.81.2 (tunnel item fast-path decoding,
  strict `ReadTunnel` key handling, `Bound` validation, and `ReadVPNFrame`
  array-header bound). No change of its own.

## v0.5.2

- Requires `logos-golang-protocol` v0.81.1 (int64 transfer bounds and pooled
  `PackIn` compression buffers). No change of its own.

## v0.5.1

- Requires `logos-golang-protocol` v0.79.0 (several frames of a track in one
  `media` item). No change of its own.

## v0.5.0

- **The link secret.** The lifecycle client keeps the `link_secret` of every
  register reply, per instance (`lifecycle.LinkSecret`, `SetLinkSecret`):
  channel-core's and factory-core's clients send it to core's module
  endpoints, which take no request without it.
- **Core's broker over TLS.** `module.BrokerURL` reads the broker's URL from
  the environment (`RABBITMQ_HOST`, `_PORT`, `_USER`, `_PASSWORD`,
  `_VHOST`), and `RABBITMQ_TLS=true` makes it `amqps` on 5671: `module.Run`
  dials it trusting core's certificate as `coretls` says
  (`LOGOS_CORE_CA_FILE`, `_CERT_SHA256`, `_TLS_INSECURE`).
- Requires `logos-golang-protocol` v0.78.0.

## v0.4.2

- Requires `logos-golang-protocol` v0.77.1 (packing pooled, a CBOR reader
  that refuses simple values the formats leave out). No change of its own.

## v0.4.1

- Requires `logos-golang-protocol` v0.77.0 (the table, event_sequence and
  media_stream results, media frames in parts, the `dev` register field of
  development instances). No change of its own.

## v0.4.0

- `logstream.Attrs(...slog.Attr)`: slog attributes built into a log record's attr structure (groups nested, values as the JSON handler writes them, at most `protocol.MaxLogAttrs`), for a channel to say who a fetched file is for (`protocol.DistributionRecipient.Details`) as its request log line does. Requires `logos-golang-protocol` v0.72.0.

## v0.3.7

- Requires `logos-golang-protocol` v0.65.0 (factory commands, and what
  came since v0.57.0: composite commands, a hello's own connections,
  connection updates, legacy commands, feedback's info level). No change of
  its own.

## v0.3.6

- Requires `logos-golang-protocol` v0.57.0 (the screenshot result, a
  check-in interval of 0). No change of its own.

## v0.3.5

- **A module registers again after core or its RabbitMQ was away.** A
  lifecycle call had no deadline: a register or heartbeat published while no
  queue took it (a RabbitMQ container recreated, as `docker compose down/up`
  does, starts as a new node without core's queue until core declares it) was
  dropped, and the module waited for its reply for good. Its session looked
  healthy, so it never heartbeated or registered again and core kept it dead.
  Now:
  - every register, heartbeat and deregister has a deadline (`WithCallTimeout`,
    default `DefaultCallTimeout`, 10s; a heartbeat's is at most its interval);
  - requests are published *mandatory* with an `expiration` of the call's
    deadline: one no queue takes comes back at once as `ErrNoRoute` (not a
    `coreerrors.Error`: callers retry it as a lost call), and core never
    handles one after its caller gave up (core's requests to modules already
    did both);
  - `lifecycle.Client.Run` ends when core leaves `heartbeat_grace_misses`
    heartbeats in a row unanswered (an error reply is an answer), so
    `module.Run` connects again and registers;
  - while the broker has no queue for core's RPC, `module.Run` tries again
    every 5s instead of backing off to 30s: core is starting on it, and the
    instance registers within seconds of it;
  - `AMQPPublisher` hands each reply to its call by correlation id: calls
    run concurrently (the lifecycle loop and a factory's `CoreClient` no longer
    wait behind each other), a closed channel fails them with
    `ErrPublisherClosed`, and `Done`/`Err` end the session (`module.Run`
    watches it) instead of every call failing on a channel that is gone;
  - a call with no reply in time is logged (`control plane: call failed`);
    before, a timeout read as the session ending and went unlogged.

## v0.3.4

- Requires `logos-golang-protocol` v0.55.0 (per-build exit codes, platform
  fields, the live build log, the desktop fronts). No change of its own.

## v0.3.3

- No change from v0.3.2: it was meant to take `logos-golang-protocol`
  v0.55.0 and kept v0.50.0 (v0.3.4 takes it).

## v0.3.2

- Requires `logos-golang-protocol` v0.50.0 (the minion config). No change of
  its own.

## v0.3.1

- Requires `logos-golang-protocol` v0.49.0. No change of its own.

## v0.3.0

- **`pkg/coretls`**: how a module trusts core's TLS certificate, from `LOGOS_CORE_CA_FILE` (a PEM trusted beside the system's), `LOGOS_CORE_CERT_SHA256` (exactly that certificate) or `LOGOS_CORE_TLS_INSECURE` (none verified, logged as a warning); `Client()` builds the process's client once. channel-core and factory-core use it for every request to core a module makes without a client of its own.

## v0.2.1

- Requires `logos-golang-protocol` v0.7.0, where the minion id is renamed to
  the build id (`BuildID`, `build_id`). Only tests used it.

## v0.2.0

What a factory SDK needs: serving a module type's own operations, and calling
core.

- **`mgmt.Router`** serves the rpc_queue: a module type's operations
  (`HandlerFunc`, by envelope type) go to their handlers, everything else to
  the management `Server`, if any. A handler error made with
  `coreerrors.New(code, message)` replies with that code (e.g. `busy`).
  `mgmt.NewAMQPConsumer` now takes a `*Router` instead of a `*Server`.
- **`module.Config.Handlers`** adds operations to the rpc_queue, which is now
  served whenever there is management or a handler.
- **`lifecycle.CoreClient`** calls core over the current session (`Call`), for
  operations a module type sends core itself; `module.Config.Core` attaches it
  to every session. Between sessions calls fail with `ErrNotConnected`.
- **`mgmt.Server.Extend(Section)`** adds a section a module type's SDK serves
  itself to a module's management: its properties, actions (with their
  handlers) and status values join the module's manifest; its `Apply` runs
  after the module's `ApplyFunc` accepted a change and never on a refused one;
  its status values cover only its own keys. A section that would make the
  manifest invalid (a reused key or action name) is refused.
- **Action conditions.** Before it runs an action for the first time, the
  `Server` checks the action's `available_when` (protocol v0.6.0) against its
  current status and effective values, and refuses with `action_unavailable`
  and the reason. A retried invocation still gets its first answer.
- **Module icons.** `lifecycle.Identity.Icon` is an optional SVG icon sent in
  `module.register` (`icon`, now a reserved register field). `module.Run`
  refuses one that fails `protocol.ValidateIcon`; without one, core shows the
  module type's default.
- **Blocked instances.** When core refuses a registration with
  `instance_blocked` (an operator blocked the instance), `module.Run` says so
  and asks again every 30 s; a running instance that gets blocked logs it at
  each heartbeat, when it asks to register again. `lifecycle.WithLogger` sets
  the client's logger (module.Run passes its own).
- **Ids are UUIDv4.** Requests made by `lifecycle` and the management
  consumer tag use `protocol.NewID`, which replaces `protocol.NewULID`.
  Received ids are opaque strings, as before.
- Requires `logos-golang-protocol` v0.6.0 (build operation types in tests,
  action conditions, icons, `instance_blocked`, `NewID`).

## v0.1.2

- Requires `logos-golang-protocol` v0.5.0 (`protocol.ServiceFactory`).

## v0.1.1

- Docs and tests: the minion-builder module type is called `factory`
  (`logos.factory.rpc.<instance>`), no longer `minion-factory`. No code
  change: routing follows whatever module type a module registers with.

## v0.1.0

Extracted from `logos-golang-channel-core` v2.2.0, where these packages were
the control plane every module shares.

- **Packages** `lifecycle`, `module`, `mgmt`, `logstream`, `logging` and
  `errors` (only the shared codes: `ERR_INVALID_INPUT`, `ERR_NOT_IMPLEMENTED`,
  `ERR_INTERNAL`).
- **RPC routing per module type**: `mgmt.RPCExchange(moduleType)` is
  `logos.<module_type>.rpc`, and `module.RPCQueue(moduleType, instance)` is
  `logos.<module_type>.rpc.<instance>`. `mgmt.NewAMQPConsumer` takes the
  exchange. Channels keep `logos.channel.rpc` unchanged.
- **Registration extensions**: `lifecycle.WithRegisterField(key, value)` adds
  a top-level `module.register` field for what a module type declares, such
  as a channel's `connection`. The lifecycle contract's own keys are reserved.
  This replaces `lifecycle.WithConnection` and `module.Config.Connection`,
  which moved to channel-core.
- `module.Run` requires `Identity.ModuleType`. Management replies are stamped
  `{module_type, instance}` (`mgmt.Server.DefaultSource`) unless
  `mgmt.WithSource` was given. Before, they were stamped `channel` with no
  instance.
