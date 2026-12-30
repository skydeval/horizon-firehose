# Hardening

A firehose consumer reads untrusted bytes from the network all day.
These are the defences between a relay and the rest of the process,
and, since 0.3.0, between the accounts it follows and the rest of the
process: a tracked account chooses where its repo is fetched from and
what that repo contains.

## Frame preflight

Before any recursive decoder runs, every frame passes two cheap checks
that allocate nothing:

1. **Size.** Frames over 5 MB (the firehose maximum) are rejected with
   `DecodeError::FrameTooLarge`. The WebSocket library would otherwise
   accept frames up to 64 MiB, and decoding one could expand to
   several hundred MB in memory.
2. **Nesting depth.** A byte-level scan walks the DAG-CBOR length
   prefixes and tracks nesting without building anything. Frames
   nested deeper than 64 levels are rejected with
   `DecodeError::FrameTooDeep`.

The depth check matters because a deep enough frame would overflow the
stack in one of the recursive decoders. A stack overflow aborts the
process outright: it cannot be caught, and on restart the relay would
send the same frame from the same cursor, so the process would crash
in a loop. The JSON conversion step keeps its own depth limit
(`DecodeError::RecordTooDeep`) in case anything ever gets past the
preflight.

## Panic isolation

Every `decode_frame` call runs inside `catch_unwind`. A caught panic is
logged at ERROR with the seq (when known) and a hex prefix of the
frame, `decoder_panics_total` goes up, and the decoder moves to the
next frame.

## Decode failures and the circuit breaker

A frame that fails to decode is logged at WARN with its seq and the
first 64 bytes in hex, `decode_errors` goes up, and the frame is
dropped.

After 10 failures in a row, the decoder tells the supervisor to drop
the connection and pick another relay, and `decoder_circuit_opens_total`
goes up. This stops one broken relay from holding the consumer
indefinitely. Any successful decode resets the count.

## Signature verification

Off by default. `verify.mode = "warn"` or `"drop"` adds a stage that
checks every `#commit` and `#sync` before it is published, and checks
every backfilled repo.

**What is checked on a live commit:**

1. The frame carries a signed commit object. It must name the same repo
   and rev as the frame.
2. Its signature must verify against the account's current signing key,
   taken from the account's DID document.
3. Each operation the frame lists (after the record filter) is looked
   up in the repo tree the commit signs: a create or update must be in
   the tree with exactly that record CID, and a delete must be absent.
4. Since 0.4.0, when the frame carries `prevData` (the root of the
   repo tree before the commit): the operations must be exactly the
   change from that tree to the signed one. Every operation of the
   frame is undone on the signed tree (a create is removed, an update
   is set back to its `prev`, a delete is put back with its `prev`),
   and the result must be the tree `prevData` names. This runs on all
   of the frame's operations, including those the record filter keeps
   out of the stream. It fails a commit that leaves an operation out,
   lists one that did not happen, or gives a wrong `prev` or a wrong
   `prevData`. It also fails a commit with two operations on one path,
   an update or delete without `prev`, a create with one, an operation
   whose action is not create, update or delete, or a CAR whose first
   root is not the commit. The check is proto-blue's
   `verify_commit_event`.

A commit without `prevData` gets checks 1 to 3 only. Hosts that predate
`prevData` send such commits, and they are not treated as failures.

A `#sync` gets checks 1 and 2 on the commit it carries. A backfilled
repo gets the signature check on its head commit, after every block has
been checked against its CID and the repo confirmed to belong to the
DID that was asked for. `identity`, `account`, `handle` and `tombstone`
events carry no signature and pass unchecked.

**What is not checked.**

- That `prevData` is the tree the repo really had before. Each commit
  is checked on its own, against the `prevData` it carries itself;
  nothing is remembered from one commit of a repo to the next. So a
  whole commit can still be withheld or replayed without any event
  failing. A consumer that needs that guarantee must follow each
  repo's `since` → `rev` chain and resync on a break.
- For a commit without `prevData`: that the listed operations are
  *all* of the change. Check 3 proves each listed operation is
  consistent with the signed tree, and nothing compares that tree with
  the one before it. Whoever relays a commit can also remove its
  `prevData` and so have it checked this way.

If a frame does not carry enough of the tree to decide an operation in
check 3, or to undo one in check 4, the commit passes on its signature
and on what could be decided, and `op_proof_incomplete_in_window`
counts it. An operation the tree contradicts fails the commit even when
another one is undecidable.

**The two modes:**

| Outcome | `warn` | `drop` |
| --- | --- | --- |
| Verified | Published | Published |
| Failed (bad signature, wrong repo or rev, an operation the signed tree contradicts, operations that are not the change from `prevData`) | **Published**, logged, counted | Not published, logged, counted |
| Signing key could not be obtained | Published, counted | Not published. In tracked mode with backfill, the repo is also backfilled again, so nothing is missed once the key can be obtained |

A backfilled repo follows the same split: with a bad signature, `warn`
publishes the snapshot and counts a failure, and `drop` fails the
backfill (`invalid_repo`) and retries it later.

**`warn` does not protect the stream.** It publishes everything,
including an event that is known to be false, such as a commit whose
signed tree contradicts its own operations. It exists to measure what
`drop` would remove before turning `drop` on. Only `drop` stamps
`"verified"` into `_cap`.

Upgrading to 0.4.0 with `verify.mode = "drop"`: check 4 is new, so a
commit that 0.3 published can now be left out. To see how many would
be, run `warn` first and watch `inversion_failures_in_window`, which
counts exactly these; the `verification_failed` lines give the reason.
Other failures stay in `signature_failures_in_window`.

**Key rotation.** A signature that fails is not rejected at once: the
account's DID document is fetched again and the check repeated against
the newest key, so commits signed right after a rotation survive. To
stop forged traffic from turning into directory load, that refetch
happens at most once per account per 60 seconds; failures inside the
window are checked against the key already fetched. An `#identity`
event for an account also discards its cached document.

**The DID cache is bounded.** DID documents are cached for
`verify.did_cache_ttl_seconds` (then refreshed in the background, and
refetched outright after 24 hours). The cache holds at most
`verify.did_cache_max_entries` documents (default 100,000) and drops
the least recently used one beyond that, so memory stays bounded even
when verifying the whole network. Concurrent lookups of one account
share a single request.

**Cost and failure behaviour.** With `repos.mode = "all"`, verification
resolves the DID of every active account on the network; a startup
WARN says so. Lookups are bounded by `verify.resolve_timeout_ms` and
retried once. While the directory is unreachable, an event whose key is
not cached holds up the cached ones behind it, to roughly
`resolve_concurrency` events per two timeouts: the stream slows down
but does not stop, and falls behind the relay as with any other
backpressure.

## Hostile repositories

A backfill parses a whole repo served by a host the account chose.
proto-blue's repo loader and its proof lookup recurse once per tree
level with no limit, so the same stack-overflow risk as for frames
applies, and the same answer is used: bound the input before the
recursive code sees it.

- **Tree depth.** Before a fetched repo is loaded, its tree is walked
  iteratively and rejected if any path is deeper than 64 levels, or if
  it reaches the same node twice (which would otherwise allow
  exponential work inside the depth limit). Real repos are far
  shallower: depth grows with the logarithm of the record count.
- **Proofs in frames.** The operation lookup on live commits is this
  project's own iterative walk with the same 64-level limit, not the
  recursive one. A frame built as a deep chain of nodes fails
  verification instead of overflowing a stack. The `prevData` check
  (0.4.0) runs after that lookup, in proto-blue, and does recurse, with
  bounds of its own: the CBOR decoder refuses a block nested too deep,
  a run of keyless nodes on top of a tree is refused beyond 128, and
  below the first node with a key every level must sit one layer
  lower, of at most 128.
- **Nesting depth.** The byte-level depth scan used for frames also
  runs on a repo's header, commit, tree nodes and every record before
  they are decoded.
- **Size.** The download is capped at `repos.max_car_bytes` as it
  streams; the `Content-Length` header is not trusted. The whole fetch
  is bounded by `repos.fetch_timeout_seconds`. DID documents are read
  up to 1 MiB. A repo over the cap is not downloaded again on a timer:
  it waits in `error` (`car_too_large`) until an operator raises the
  limit or asks for a resync, and its live events are skipped
  meanwhile, so an oversized repo costs one partial download, not one
  per retry.
- **Panics.** Each backfill, and each verification, runs under
  `catch_unwind`. A panic fails that one repo or event.
- **Crash-loop guard.** Some failures cannot be caught (an abort, an
  out-of-memory kill). A worker therefore records, durably, which repo
  it is parsing for exactly as long as it is parsing it. After an
  unclean exit, a repo with that record counts one crashed attempt; at
  three it is set aside (`error`, reason `suspected_crash`, retried
  after 1 hour, doubling to 24). One repo that kills the process
  cannot keep it in a restart loop, and a repo that was merely being
  downloaded when the process died for another reason is not blamed.
  Clean restarts never count.

## Fetch targets

The PDS a repo is fetched from comes from the account's DID document,
and for a `did:web` account the document itself comes from a host named
in the DID. Both are chosen by the account, so by default
horizon-firehose will not let them point it at arbitrary places:

- The URL must be `https`.
- The host must resolve **only** to public addresses. Loopback,
  private (RFC 1918, unique-local), link-local (including the
  `169.254.169.254` metadata address), carrier-grade NAT, multicast,
  unspecified and reserved ranges are refused, as are IPv6 addresses
  that embed a non-public IPv4 one. The check is made on the addresses
  the connection will actually use, inside the HTTP client's resolver,
  so a name cannot pass the check with one address and connect to
  another. IP literals are checked in every spelling.
- **A redirect is a new target, held to the same rules.** Some PDS
  hosts answer `getRepo` with a redirect to the host that holds the
  repo, so up to three redirects are followed for one fetch. Each one
  must be `https`; if its host is an IP literal, that address must be
  public (a literal is never resolved, so it is checked on the spot);
  and a host name goes through the same resolver check as the first
  one when the connection is made. A redirect that breaks a rule, or a
  fourth redirect, fails that backfill with `redirect_refused`, and
  nothing is sent to where it pointed. The same holds for a `did:web`
  document.
- Proxy settings from the environment (`HTTPS_PROXY` and the like) are
  not used for these fetches, because behind a proxy the name is
  resolved by the proxy and the address check could not be made.

A refused target fails the backfill with `fetch_target_refused`.

`repos.allow_private_fetch = true` lifts the scheme check, the address
check and the proxy rule together, with a startup WARN. It is meant for
a local test PDS. **It is also the only way to fetch through an egress
proxy**: if your network requires one, you must set it, and you then
rely on the proxy to keep these fetches away from internal addresses,
because the built-in address check is off. There is no setting that
uses a proxy and keeps the address check. With the setting on,
redirects are followed without the scheme and address checks; the limit
of three stays.

`verify.plc_url` is operator configuration and is not restricted.

## HTTP server

The admin API and the stream are served only in tracked mode or with
the WebSocket output; otherwise no port is opened.

- The default bind is loopback (`127.0.0.1:2480`).
- With `server.token` set, every request except `GET /health` needs
  `Authorization: Bearer <token>`. The comparison is constant-time and
  happens before routing, so an unauthenticated caller cannot tell
  which paths exist.
- A non-loopback bind without a token is refused at startup, unless
  `server.allow_insecure_bind = true` (logged as a WARN).
- There is no TLS on this listener. Across hosts, put it behind a
  reverse proxy or a private network; the token alone travels in
  clear text otherwise.
- The token can remove tracked repos and read the whole stream. Treat
  it as a secret and supply it through
  `HORIZON_FIREHOSE_SERVER__TOKEN`.

## TLS

Two TLS paths are compiled in, and config picks one:

- **Default (`tls_extra_ca_file = ""`).** The platform's native TLS
  stack (OpenSSL on Linux), verifying against system roots.
- **Custom CA (`tls_extra_ca_file = "/path/ca.pem"`).** rustls with the
  system roots plus every certificate in the given PEM file, applied to
  every handshake.

The custom CA file is loaded at startup, before anything connects. A
missing file, bad PEM, a file with no certificates, or a certificate
rustls rejects all stop startup with an error naming the path. Failing
early is deliberate: an ignored CA would otherwise surface later as a
confusing handshake failure.

There is an `--insecure-dev-mode` flag for local testing. It only
exists in debug builds and cannot be compiled into a release binary.

## Credentials

- Relay URLs that contain userinfo (`wss://user:pass@host`) are
  rejected when the config loads.
- As a second layer, `config::sanitize_ws_url` strips userinfo from any
  relay URL before it is logged, put in metrics, or written to an
  event's `_relay` field.
- `startup_metrics` uses a fixed field allowlist and reports only the
  Redis host, never the full Redis URL, and the server's bind address,
  never its token.

## Config validation

- `[relay]` is required, and so is `[redis]` unless
  `output.kind = "websocket"`. There are no defaults that could point a
  deployment at the wrong relay or someone else's Redis.
- The 0.3.0 sections are optional and fully defaulted, and their
  combinations are checked at startup: a state directory where one is
  needed, a token on a non-loopback bind, valid DIDs in `repos.dids`.
- Unknown fields are rejected.
- Relay URLs must include `/xrpc/com.atproto.sync.subscribeRepos`. The
  WebSocket client does not add it, and the full URL is part of the
  relay's identity for cursor keys.
- `config_version` newer than the binary supports is rejected with a
  migration message. Older versions are accepted with a WARN.

A version bump is required for any new required field, any removed or
renamed field, any default change that alters behaviour, and any change
in meaning of an existing field. Adding optional fields with
backward-compatible defaults, or new sections, does not need one.

## Supply chain

proto-blue is pinned by commit SHA in `Cargo.toml`, and CI checks the
SHA resolved in `Cargo.lock` against
`.github/expected-proto-blue-sha.txt` to catch upstream force-pushes.
`cargo audit` runs on every push.

## Container

The runtime image is `gcr.io/distroless/cc-debian12:nonroot`: no
shell, no package manager, running as UID 65532. CI fails the build if
the image exceeds 50 MiB.
