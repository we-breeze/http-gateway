# Breeze HTTP Gateway

## Application-wide CORS

CORS is disabled by default. Enable it on the gateway to handle preflights
before business route selection and recording admission:

```rust,ignore
use brz_http_gateway::{Cors, Gateway};

let mut cors = Cors::permissive();
cors.allow_credentials = true;
cors.expose_headers = vec!["Content-Disposition".into(), "X-Request-ID".into()];
// Optional application-specific request headers that affect preflight caching.
cors.extra_preflight_vary = vec!["X-Preflight-Variant".into()];
let gateway = Gateway::new(routes, api, &python_upstream)?.with_cors(cors)?;
```

OPTIONS requests with Origin and Access-Control-Request-Method are answered
locally. They need no OPTIONS route entry or business handler, work with an
empty route table and unavailable origins, and do not acquire recording slots
or reach either upstream. This also means downstream Recorders will not capture
those preflights. Ordinary OPTIONS and actual business requests keep their normal
routing. A denied preflight returns 400; a permitted one returns 200 with `OK`.
Preflight responses omit Access-Control-Expose-Headers and vary by request
method/header names, plus Origin when reflected. Additional Vary members can
be configured with `extra_preflight_vary`; they grant no extension permissions.
Actual responses use `expose_headers` and do not inherit preflight-only Vary
members.

The gateway applies the same policy to matched responses, fallback responses,
and gateway error responses, without buffering response bodies. It replaces
upstream CORS fields and preserves other headers, including repeated Set-Cookie
and existing Vary values. Configure CORS once at the public boundary; inner
servers can leave CORS disabled.

### Response-local decisions and trusted HTTP origins

An in-process `MatchedService` can insert `ResponseCors::Skip` in its response
extensions to preserve its headers without applying CORS or adding Vary: Origin.
A status code alone never disables the boundary policy: ordinary business 500
responses still receive CORS. Preflights continue to run before dispatch.

For a separate controlled internal HTTP server, opt in on both ends:

```rust,ignore
// Internal brz-http-server listener (not the public listener).
let config = brz_http_server::ServerConfig {
    export_cors_policy: true,
    ..Default::default()
};
// Explicitly rendered outside the application's normal CORS boundary.
let response = brz_http_server::Response::empty(http::StatusCode::INTERNAL_SERVER_ERROR)
    .without_cors();
// Matched gateway origin; normal fallback origins remain untrusted.
let api = brz_http_gateway::OriginService::new(&internal_origin)?.with_response_cors();
```

The server exports `x-breeze-response-cors: skip` only when configured, and the
selected `OriginService` converts it into an in-memory response decision only
when explicitly trusted. One exact `skip` is required; invalid or repeated
values retain ordinary CORS. In-memory extensions cannot cross HTTP by themselves.
The gateway removes the reserved header from client requests and every public
response, including fallback responses and responses when CORS is disabled.
No status/body inspection, body buffering, route-specific exceptions, or client
request controls are involved. Leave trust/export disabled for public or
uncontrolled origins. Existing response headers, cookies and streaming remain
intact when skipping the policy.

Method names and their order are explicit and configurable, including QUERY.
The application supplies its policy; enabling CORS does not discover business
routes or change which methods a handler accepts.

The shared policy is a pinned registry dependency; a sibling checkout is not
required to build or publish this package.

## Overview

`brz-http-gateway` is a reusable HTTP/1.1 migration gateway. Typed route rules
select requests for an application service; every unmatched request is streamed
to a fallback origin. Ordinary proxy paths preserve request and response streaming,
repeated headers such as `Set-Cookie`, connection cancellation/backpressure, and
HTTP upgrades such as WebSocket.

The listener and generic Upgrade/relay machinery are provided by
`brz-http-server` with its optional `hyper` feature. The gateway owns HTTP route
selection and upstream choice. After a backend returns HTTP 101, the fixed
client/backend connection pair relays bytes without inspecting WebSocket or
Socket.IO frames. Namespace, event, room and ACK handling belongs to the backend.
Ordinary keep-alive HTTP requests still route independently. Multi-backend
Engine.IO polling needs separate cross-request affinity; Redis event delivery
does not provide transport-session affinity.

The crate contains no Wegent or Python-specific behavior. An empty route table
is a transparent all-fallback configuration.

```rust,no_run
use brz_http_gateway::{Gateway, RejectMatched, RouteTable};
use http::Uri;

let upstream: Uri = "http://127.0.0.1:9000".parse()?;
let gateway = Gateway::new(RouteTable::empty(), RejectMatched, &upstream)?;
# Ok::<_, Box<dyn std::error::Error>>(gateway)
```

Use `OriginService` as the selected service when matched routes are hosted by a
separate HTTP server. This keeps the gateway protocol layer independent from
the application framework behind it.

Route configuration is TOML:

```toml
routes = []

# [[routes]]
# methods = ["GET", "HEAD"]
# path = "/api/health"
# Literal paths are exact. Use `:name` for one path segment or terminal
# `*name` for the remaining path segments.
```

Only an origin-only `http://` fallback URL is accepted. TLS termination and
HTTP/2 can be provided by an outer ingress; the local fallback hop remains
HTTP/1.1 so upgrade tunneling is explicit and deterministic.

## Route exclusions

Use `[[exclude]]` to send matching requests directly to the fallback origin,
even when an exact or wildcard `[[routes]]` entry selects them:

```toml
[[exclude]]
methods = ["GET"]
path = "/api/events"

[[routes]]
path = "/api/*path"
admission = { provider = "recorder", scope = "all-apis", acquire_timeout_ms = 50 }
```

Exclusions take precedence regardless of configuration order. Excluded requests
skip the selected service and `try_acquire`, retaining the fallback's streaming
behavior. In this example, `POST /api/events` remains eligible for recording.
Exclusions use the same exact paths, `:name` parameters and terminal `*name`
templates as routes; omitted or empty `methods` means all methods. Matching uses
only the raw request path, without the query string. Invalid exclusions fail
configuration loading. Provider registration is still validated for every route.

Rust callers constructing `RoutesConfig` literals can use
`RoutesConfig { routes, ..RoutesConfig::default() }` when no exclusions are needed.

## Recording admission

Selected APIs can share non-waiting admission across gateway processes:

```toml
[[routes]]
methods = ["POST"]
path = "/api/orders"
admission = { provider = "recorder", scope = "all-writes", acquire_timeout_ms = 50 }

[[routes]]
methods = ["PUT", "DELETE"]
path = "/api/orders/:id"
admission = { provider = "recorder", scope = "all-writes", acquire_timeout_ms = 50 }
```

Register named `AdmissionProvider` implementations in an `AdmissionRegistry`
and pass it to `Gateway::with_admission`. An unknown provider returns
`GatewayBuildError::MissingProvider` at construction, including with
`Gateway::new`. Overlapping routes use the first matching entry. Rules without
admission retain normal matched-service dispatch; unmatched requests use the
fallback origin.

Rust callers constructing `RouteRule` literals must include `admission: None`
for unrestricted routes. `Gateway::new` now returns `GatewayBuildError`, which
wraps origin validation errors as well as missing-provider errors.

`AcquireOutcome::Busy`, `NoRecorder` and `NotParticipant` send a selected request
to the fallback. Backend errors, invalid recorder URLs, acquisition timeouts
and participation loss during acquisition also use the fallback: the
application request has not been sent to the recorder. `acquire_timeout_ms`
limits only acquisition and defaults to 50 ms. A timed-out Redis reservation
may remain unused until its TTL expires; it does not cause a recorder write.

For acquired recording routes, `OriginService` forwards to the recorder and
replays the request once to the original origin on an explicit HTTP 404.
Connection failures before request dispatch, such as a stopped recorder or
connection refusal, also replay once to the original origin. Failures after
dispatch and other status codes, including 504, do not trigger fallback.
Ordinary migration routes without admission do not retry on either outcome.
Recording requests retain their complete body and trailers in memory for this
retry; responses and other proxy paths remain streamed. HTTP upgrade handshakes
follow the same retry rules until a backend accepts the upgrade. After a 101,
the gateway streams the tunnel without retrying. Custom `MatchedService`
implementations own their response handling.

An acquired `AdmissionTicket` travels in request extensions and in the reserved
`x-breeze-admission-scope` / `x-breeze-admission-token` headers. Client-supplied
values are removed before dispatch. Dropping a ticket or ending a gateway
connection does not release its reservation. A completion adapter releases it
after case finalization, or Redis reclaims it when its TTL expires.

Enable `redis-recording` for `redis_admission::RedisAdmissionProvider`, which
uses the published `brz-redis` crate as an optional dependency:

```rust,no_run
# #[cfg(feature = "redis-recording")]
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
use std::path::Path;
use brz_http_gateway::{AdmissionRegistry, Gateway, OriginService, RouteTable, RoutesConfig};
use brz_http_gateway::redis_admission::{GatewayLeaseConfig, RedisAdmissionProvider};
use brz_redis::RedisService;

let redis = RedisService::single("127.0.0.1:6379").await?;
let provider = RedisAdmissionProvider::new(
    redis, "recording:orders", "recording:orders:url",
)?
.with_gateway_limit(GatewayLeaseConfig::new("gw-17"))?;
let mut registry = AdmissionRegistry::new();
registry.register("recorder", provider)?;
let routes = RouteTable::compile(RoutesConfig::load(Path::new("routes.toml"))?)?;
let recorder = OriginService::from_admission();
let gateway = Gateway::with_admission(
    routes, recorder, &"http://original:9000".parse()?, registry,
)?;
# let _ = gateway;
# Ok(())
# }
```

Recorder-side applications that only use the Redis registration and admission
APIs can set `default-features = false, features = ["redis-recording"]`. The
`route-config` feature exposes route validation without the proxy or server.
The default `http-gateway` feature includes both route validation and serving.

Every gateway in a recorder group must enable `with_gateway_limit` before
cloning/registering its provider. This starts one background task shared by its
clones. Use a unique `instance_id` for each gateway, or leave it empty (including
whitespace-only values) to generate a random `gw-<32 hex>` ID at provider
startup. The generated ID stays unchanged across renewals and provider clones;
a new provider startup generates a new ID. Explicit IDs, such as a Pod name or
an application-supplied IP/process label, are preserved. Automatic IDs require
no network-interface discovery. All gateways use the same Redis topology
and key prefix across the group. The global limit N is read from the Redis
string `<key_prefix>:max-gateways`, independent of API rules in `routes.toml`.
Its value must be a nonnegative decimal integer; `0` or a missing key pauses
participation. Invalid values or configuration lookup failures revoke local
eligibility. There is no gateway-local default for N.

At most N gateways own participation slots. Leases default to 30 seconds, with
renewal attempts approximately every 10 seconds and 20% jitter. Standbys start
with a randomized delay and wait 10–12 seconds between unsuccessful elections,
so an incoming request never triggers a quota lookup or election.
`GatewayLeaseConfig::lease_ttl` and `refresh_interval` are configurable; refresh
must be at most one third of TTL. Nonparticipants use a local eligibility check
and send requests straight to the original path without contacting Redis or
the recorder. Renewal failure revokes local eligibility; local eligibility also
expires even if the background task is delayed. Unknown acquisition/renewal
outcomes reconcile the same slot before attempting another.

Dropping the last provider clone stops renewal. Replacement happens after the
slot expires, so the group can temporarily have fewer than N participants.
Each new provider generates a fresh boot token, including when an instance ID
is reused. Successful renewal atomically compares this token before `PEXPIRE`.
Each background cycle reads N from the Redis writer. Increasing N lets standbys
fill the additional slots. Decreasing N revokes slots whose index is outside
`0..N` and releases them with a token-checked delete. Limit changes take effect
as gateways refresh; a lower limit is not enforced instantaneously across all
instances. Already admitted recordings continue and retain their request slot.
`is_participating()` reports local eligibility without a Redis request.
A provider without `with_gateway_limit` is unrestricted; this is
useful for completion adapters, which should not take gateway slots.

Old participation keys can briefly remain during shrinking or TTL recovery.
The request keys depend on the selected admission protocol.

| Key | Value | Expiration |
| --- | --- | --- |
| `recording:orders:url` (configurable) | Plain HTTP origin, or owned JSON address with optional `max_inflight` | Managed by the address publisher |
| `recording:orders:max-gateways` | Decimal N, e.g. `2` | Configuration, no default TTL |
| `recording:orders:gateway:0` through `:gateway:N-1` | `<instance-id>:<32 hex boot token>` | 30 seconds, renewed |
| `recording:orders:inflight:all-writes` | `<64 hex request token>` | 60 seconds, receiver can renew |
| `recording:orders:inflight` | Sorted set of global request tokens, scored by expiration | Each member expires independently, receiver can renew |

Publish the recorder's origin-only HTTP URL and global participation limit:

```text
SET recording:orders:url http://10.0.0.12:9001
SET recording:orders:max-gateways 2
```

For a recorder with readiness and heartbeat, `RecorderRegistration::new(redis,
url_key, origin, Duration::from_secs(30))` supplies an exclusive address lease.
`register()` uses SET NX PX with a fresh boot owner in the JSON value; `renew()`
and `unregister()` compare the full value before changing it. Callers publish
after readiness and schedule renewal (for example every 10 seconds). A stale
owner cannot renew or delete a replacement; expiry permits replacement after a
crash. These primitives create no background task on their own. The externally
managed plain URL format remains supported.

For global recording, configure the gateway with
`gateway.with_global_recording("recorder", 50)?`. Before publishing its
address, the recorder advertises the same capacity as its HTTP ingress with
`registration.with_max_inflight(NonZeroU32::new(8).unwrap())?`. The lease
includes a positive `max_inflight` JSON field, including when the requested
capacity is one. Global admission requires this field. After lookup, Redis
atomically reclaims expired entries and reserves a request only when the
shared pool has capacity. If configured, the existing per-API case quota is
checked and incremented atomically on the count key, with scope-free ticket
release if the quota has already been reached.

Use the same single Redis writer for Recorder and gateway. The Recorder
loads the global reservation script with `SCRIPT LOAD` before publishing its
address and checks the script cache during address renewals. All global lease
operations use `EVALSHA` and pass the current Unix time in milliseconds so
Redis can replicate the script deterministically. Keep gateway, Recorder and
Redis host clocks synchronized. A cache miss returns an error to the caller. The
Recorder restores the cache on its next successful address heartbeat, or
when it republishes after Redis loses the address.

The gateway attaches only `x-breeze-admission-token` in global mode. The
recorder reads it with `AdmissionTicket::from_global_headers` and calls
`RedisAdmissionProvider::renew` and `complete` for that ticket. Both operations
address only the matching live reservation. A long-running request can hold
one slot while other admitted requests use the remaining slots.

For participating gateways, each request first uses `GET <recorder_url_key>` on
the Redis writer unless a local retry cooldown is active. A missing address
permits fallback; failures or invalid URLs are errors and the gateway also
falls back. Missing/invalid discovery, Redis errors and acquisition timeouts
start a 10 second cooldown shared by all provider clones and request scopes.
During that period requests fall back locally without any request-level Redis
commands. The next request after expiry may retry; other concurrent requests
fall back immediately while that attempt runs. Healthy global discovery and
reservation can run concurrently. Cancellation during discovery or acquisition
also starts the cooldown. Successful discovery and a definitive reservation
result clear the cooldown. Busy request slots are not cached, allowing
admission as soon as the recorder releases its slot.
In scoped mode, acquisition uses one
`SET <prefix>:inflight:<scope> <token> NX PX 60000`. All APIs recorded by one
single-case recorder must share the same scope; separate scopes permit separate
concurrent requests.

The recorder needs no start handshake. An outer completion adapter can retain
the ticket from `AdmissionTicket::from_headers` and call
`provider.complete(&ticket)` after the case and its dependencies finalize,
including failed cases whose work has ended. Completion uses a token-checked
atomic Lua delete so a late callback cannot release a newer request. The
business recorder does not need to know the originating gateway or Redis.
`provider.owns(&ticket)` supplies writer-side token validation before dispatch
when the receiving adapter requires it.

`RedisAdmissionProvider::with_ttl` can override the default 60 second request
TTL. The receiver can call `provider.renew(&ticket)` to atomically extend its
current reservation by that configured TTL, scheduling renewal before expiry
(for example every `provider.reservation_ttl() / 3`) until the case and dependencies
finish. It returns false for an expired, missing, or replaced token and never
recreates the slot.
Redis failures remain errors; a receiver that loses ownership must stop accepting
new case work and retain its local single-case guard until its old work stops.
Renewal does not depend on gateway participation or recorder discovery.
Without renewal, a case exceeding TTL can overlap a newly admitted request, so
the recorder must always retain its local single-case admission check. If no
completion callback runs, including a rejected recording request, the request
slot is recovered by TTL. Scheduling and integration into `traffic-e2e` remain
application-owned.

Validation:

```sh
cargo test --locked
BREEZE_REDIS_TEST_ENDPOINT=127.0.0.1:6379 cargo test --locked --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
```

Live Redis tests skip when `BREEZE_REDIS_TEST_ENDPOINT` is unset. Redis failure
and malformed-reply fixtures run without an external server.

`serve` applies bounded defaults: 65,536 downstream connections, a 32 KiB
request-head buffer, a 15 second request-head timeout, and `TCP_NODELAY`.
Use `serve_with_config` with `GatewayConfig` when an application needs different
listener limits. Ordinary proxy requests and all responses remain streamed
without a whole-request timeout; acquired recording requests buffer their body
to support the connection-failure and explicit 404 retries described above.
Proxied upgrade tunnels keep their accepting connection's permit until both
sides finish. They participate in `shutdown_grace`; after the grace period,
the server cancels the tunnel and closes both sockets. Cancelling the server
future also cancels its proxy tunnels. Applications calling `Gateway::handle`
from their own listener retain responsibility for that listener's resource and
shutdown management.

Enable `fallback-log` to emit access events only when a request is forwarded to
the fallback origin. With `brz-logs`, they are written to `fallback.log` in
positional form with method, raw target, status, elapsed time, request length,
and response length. Unknown lengths use `-`:

```text
2026-09-19 18:13:02 [FALLBACK] GET /api/quota?q=a 200 102ms - 133
```

## Redis API policy and per-path case limits

Enable `redis-recording` and use global recording admission to select APIs from
Redis without listing them in `routes.toml`. The caller keeps its ordinary
business routing; for a hybrid application, install this gateway in the Python
fallback branch after selecting Rust-owned APIs.

```rust,no_run
# #[cfg(feature = "redis-recording")]
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
use brz_http_gateway::{AdmissionRegistry, AdmissionRule, Gateway, OriginService, RouteTable};
use brz_http_gateway::redis_admission::{GatewayLeaseConfig, RedisAdmissionProvider};
use brz_redis::RedisService;

let redis = RedisService::single("127.0.0.1:6379").await?;
let provider = RedisAdmissionProvider::new(
    redis, "recording:wegent", "recording:wegent:url",
)?
.with_gateway_limit(GatewayLeaseConfig::new(""))?;
let mut registry = AdmissionRegistry::new();
registry.register("recorder", provider.clone())?;
let gateway = Gateway::with_admission(
    RouteTable::empty(), OriginService::from_admission(),
    &"http://original:9000".parse()?, registry,
)?
.with_recording_admission(AdmissionRule {
    provider: "recorder".into(),
    scope: "all-apis".into(),
    acquire_timeout_ms: 50,
})?;
# let _ = gateway;
# Ok(())
# }
```

`with_recording_admission` applies to every non-excluded path, including an empty
route table. It takes precedence over route-level admission on this gateway.
Existing `routes.toml` exclusions and application-wide CORS preflights still take
precedence. Use the same scope as the Recorder: scope/token headers and
`<prefix>:inflight:<scope>` retain their existing protocol.

Two keys are added per business prefix; neither includes scope:

| Key | Type | Contents and access |
| --- | --- | --- |
| `<prefix>:api-policy` | String | JSON policy, read at startup and periodically |
| `<prefix>:api-counts` | Hash | API path/pattern field, integer admitted-case count |

Publish the example with:

```sh
redis-cli -x SET recording:wegent:api-policy < config/api-policy.json
redis-cli SET recording:wegent:max-gateways 2
```

The policy has three optional fields:

```json
{
  "case-limit": 200,
  "includes": [
    { "path": "/api", "match": "prefix" },
    { "path": "/api/:id/xxx", "match": "exact" }
  ],
  "excludes": [{ "path": "/socket.io", "match": "prefix" }]
}
```

- Missing or empty `includes` allows all paths. Missing `excludes` excludes none.
- `prefix` is the default match kind and uses literal path segments: `/api`
  includes itself and `/api/...`, but not `/apix`. A trailing slash on the prefix
  is normalized. Prefix `/` includes all paths.
- `exact` matches the complete path and supports router case patterns such as
  `:id` and terminal `*rest`. Query parameters are ignored. Rules apply to every
  HTTP method, and any exclusion wins.
- An included exact rule supplies the counter field, e.g. `/api/:id/xxx` for
  `/api/123/xxx` and `/api/456/xxx`, even when a broader prefix also includes them.
  Multiple matching exact rules use declaration order. Prefix-only matches use
  the actual path. GET, POST and other methods share the same field and limit.
- `case-limit` is one nonnegative integer upper bound for each API path, not a
  combined budget for an entire prefix. Zero disables new recordings. Omitting
  it leaves recordings uncapped and skips both counter commands.

`RedisAdmissionProvider::load_policy().await` performs one bounded (200 ms) load,
compiles changed rules, and atomically replaces a snapshot shared by all provider
clones. Unchanged values are not recompiled. Concurrent loads are serialized.
With `with_gateway_limit`, the existing participation task loads immediately,
then refreshes policy after its lease work on every cycle, including on standbys
(approximately 10 seconds by default). Background loads are additionally capped
at one quarter of the lease refresh interval so short custom leases retain time
to renew. Policy errors preserve the previous snapshot and do not revoke a valid
gateway lease. No additional refresh task or per-request task is spawned.

Until the first successful load, global recording falls back locally. A missing
policy key successfully loads the default: all paths, no case cap. Deleting the
policy therefore restores that default; use `case-limit: 0` or
`<prefix>:max-gateways = 0` to pause recording. Without `with_gateway_limit`, the
caller must invoke `load_policy` and own subsequent refresh scheduling.

For eligible requests, Redis operations are sequential and use the existing
client/writer routing:

```text
GET <recorder_url_key>                 # missing: fallback, no counter access
HGET <prefix>:api-counts <path>        # at limit: fallback; missing count is 0
SET <prefix>:inflight:<scope> <token> NX PX <ttl_ms>
HINCRBY <prefix>:api-counts <path> 1   # only after acquiring the request slot
```

The check, reservation and increment use ordinary commands; quota enforcement
is approximate. Busy slots do not increment counts, and quota exhaustion does
not start discovery cooldown. Errors/timeouts before dispatch use the existing
fallback and cooldown behavior. A reservation may remain until TTL if counting
fails or acquisition is cancelled after SET. A count may remain consumed without
a recorded case when forwarding subsequently fails. Recorder-side ownership
checks, renewal, completion and local single-case protection remain unchanged.

Reset counts once in the recording controller after the previous round has
finished and before exposing a new round:

```redis
DEL recording:wegent:api-counts
```

Gateway startup and policy reload never reset counts. Exhausted counts are not
cached locally, so a reset or increased limit can admit requests on the next
check (a changed limit first needs its ordinary policy refresh).

Performance: policy matching uses compiled router indexes and an atomically
shared snapshot, borrowing the counter path without allocating an API string.
Local policy rejection and nonparticipation issue zero request-level Redis
commands. Missing-recorder cooldown still avoids repeated Redis attempts.
An eligible request without a Recorder issues only the address GET; an exhausted
API uses GET + HGET; a busy slot uses three commands. Successful capped admission
uses four commands versus the two-command legacy path, adding two sequential
Redis round trips. Uncapped admission retains two commands. Each gateway adds
one background policy GET per refresh cycle. No new quota Lua script is used.

The old `AdmissionProvider::try_acquire(scope)` and route-level admission remain
lock-only. Global admission calls the new `try_acquire_request(scope, path)`;
its default delegates to the old method for existing custom providers. Custom
matches over `AcquireOutcome` should also handle the new normal fallback results
`NotEligible` and `QuotaExhausted`.

Focused verification and an opt-in CPU microbenchmark:

```sh
cargo test --locked --all-features --test redis_policy
cargo test --locked --release --all-features policy_match_cost -- --ignored --nocapture
cargo test --locked --release --all-features --test redis_policy loopback_admission_cost -- --ignored --nocapture
```

A local release-build sample with 100 rules and mixed hits/misses measured
60 ns for the router alone and 153 ns for policy matching plus snapshot access
(about 93 ns additional CPU). The loopback RESP fixture measured admission plus
completion at 163 microseconds for legacy admission and 265 microseconds with
counting. These are single development-host samples: the fixture is not Redis,
and neither benchmark includes business HTTP forwarding or measures production
latency percentiles. The command-count tests establish the additional two Redis
round trips; production overhead depends primarily on the Redis RTT.

Set `BREEZE_REDIS_TEST_ENDPOINT` to run the opt-in real Redis coverage, including
independent clients, shared path counts, limits and reset recovery. It creates
uniquely prefixed keys and deletes its policy/count data after success.

## Crate naming

The package is `brz-http-gateway`; import it as `brz_http_gateway`.
