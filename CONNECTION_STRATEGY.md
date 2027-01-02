# Connection strategy and migration

The new constructors retain inputs, resolve them afresh for each physical
connection, and keep parsed state private. They coexist with the legacy APIs.
The compatibility target is libpq **19.0**, PostgreSQL commit
`5c839a2a08b9b87a349be97371fac6c5a2873b10`; this is not a claim of complete libpq
feature parity.

## Entry points

```go
low, err := pgconn.Connect2(ctx, connString, pgconn.ConnectOptions2{})
conn, err := pgx.Connect2(ctx, connString, pgx.ConnectOptions2{})
pool, err := pgxpool.New2(ctx, connString, pgxpool.Options{})
db := stdlib.OpenDB2(connString, stdlib.Options2{})
```

Pass options by value. Nil callbacks request defaults. For execution and pool
settings, explicit Go options take precedence over the connection string, which
in turn takes precedence over defaults. A nil pointer leaves the string setting
in effect. A pointer to zero overrides it. The two scalar pool fields,
`MaxConns` and `HealthCheckPeriod`, override the string only when nonzero.

A nil `ConnStringAllowedKeys` permits all supported keys. An empty slice rejects
all string keys. The allow-list applies to the entire original string, including
aliases, repeated keys, execution settings, and pool settings. Environment and
service configuration are trusted inputs. The new APIs reject unsupported
client settings and unknown keys.

`pgx.Connect2` returns `*pgx.Conn`; `pgxpool.New2` returns `*pgxpool.Pool`.
Both paths use the existing connection, pool, acquired-connection, and transaction
types. `Config()` returns an independent snapshot for either path.

For a `Connect2` connection, `Connect2String` and `Connect2Options` capture the
original arguments. `ConnString()` also returns that string. Cache capacities and
query mode report the effective execution settings. The embedded `pgconn.Config`
is empty: it does not describe the selected endpoint or resolved environment,
service, password, or TLS settings. Use `conn.PgConn().ConnectionInfo()` for the
selected endpoint. Its `TLS` field contains a `*tls.ConnectionState` snapshot,
or nil for plaintext or before a successful handshake. Provider callbacks receive
nil before TLS is established; later hooks, errors, and connection snapshots include
negotiated state where available. Nested TLS slices and certificates are shared
with crypto/tls and must be treated as read-only.

For a `New2` pool, `pool.Config().ConnString()` returns the full original string.
`New2Options` captures all original pool and connection options, including whether
pointer settings were omitted or explicitly zero. The lifecycle fields report
effective pool settings. The nested `ConnConfig` captures the inputs passed to
`pgx.Connect2`, with the pool settings removed. Inspect an acquired connection's
config for the effective execution settings.

```go
config := conn.Config()
replacement, err := pgx.Connect2(ctx, config.ConnString(), *config.Connect2Options)

poolConfig := pool.Config()
replacementPool, err := pgxpool.New2(ctx, poolConfig.ConnString(), *poolConfig.New2Options)
```

Reusing these arguments repeats input resolution; it does not freeze the prior
connection's destination or external settings. Config snapshots and their `Copy`
methods copy pointer values and slices. Callbacks and tracer implementations
remain shared references. Editing a snapshot does not change existing objects
or the inputs used for future physical connections in a pool.

Passing these snapshots to `ConnectConfig` or `NewWithConfig` panics: those
constructors require configs created by their corresponding `ParseConfig` functions.
Use the original string and captured options with `Connect2` or `New2` instead.
Legacy configs retain their original semantics, and legacy constructors ignore
the added input fields.

`Connect2` uses the existing `ConnectTracer` interface. At start, `ConnConfig` is
an independent captured-input snapshot; its legacy connection fields are empty
and execution settings have not been resolved. Tracers must inspect the new input
fields or the final connection's `ConnectionInfo()` rather than assume legacy
fields describe the new path. The built-in logger reports destination information
without logging the captured connection string or credentials.

### Connection initialization

`pgx.Connect2` buffers setup notifications for `WaitForNotification` only from
the selected session. An explicit `OnNotification` handler receives notifications
directly from each attempt and disables buffering.
Low-level `pgconn.Connect2` consumers must supply `OnNotification` to receive
notifications; pgconn does not buffer them without a handler.

### Execution and pool settings

Use either keyword/value syntax or a PostgreSQL URL. For example, these strings
give `pgxpool.New2` the same pool limit and query mode.

```text
host=localhost dbname=app pool_max_conns=10 default_query_exec_mode=exec
postgres://localhost/app?pool_max_conns=10&default_query_exec_mode=exec
```

`pgxpool.New2` reads the eight pool settings once and passes the remaining
string to `pgx.Connect2` for each physical connection. `pgx.Connect2` reads the
three execution settings before calling `pgconn.Connect2`. Each layer checks
its settings even when Go options override them. If a key occurs more than
once, the last value wins. Direct calls to `pgx.Connect2` reject pool keys.
Direct calls to `pgconn.Connect2` reject both groups.

| Connection string | Go override | Default |
| --- | --- | --- |
| `statement_cache_capacity` | `pgx.ConnectOptions2.StatementCacheCapacity` | 512 |
| `description_cache_capacity` | `pgx.ConnectOptions2.DescriptionCacheCapacity` | 512 |
| `default_query_exec_mode` | `pgx.ConnectOptions2.DefaultQueryExecMode` | `cache_statement` |
| `pool_max_conns` | `pgxpool.Options.MaxConns` | Greatest of 4, `runtime.NumCPU()`, and the two pool minimums |
| `pool_min_conns` | `pgxpool.Options.MinConns` | 0 |
| `pool_min_idle_conns` | `pgxpool.Options.MinIdleConns` | 0 |
| `pool_max_conn_lifetime` | `pgxpool.Options.MaxConnLifetime` | 1h |
| `pool_max_conn_lifetime_jitter` | `pgxpool.Options.MaxConnLifetimeJitter` | 0 |
| `pool_max_conn_idle_time` | `pgxpool.Options.MaxConnIdleTime` | 30m |
| `pool_health_check_period` | `pgxpool.Options.HealthCheckPeriod` | 1m |
| `pool_ping_timeout` | `pgxpool.Options.PingTimeout` | 0 (no timeout) |

Use `pgxpool.Options.Connection` for pgx overrides on a pool. This example
overrides the pool minimum with zero and sets the statement cache size to 128.

```go
var minConns int32
capacity := 128
pool, err := pgxpool.New2(ctx, connString, pgxpool.Options{
    MinConns:   &minConns,
    Connection: pgx.ConnectOptions2{StatementCacheCapacity: &capacity},
})
```

Zero cache capacities disable the corresponding caches. A zero
`MaxConnLifetime` disables age-based expiration. A zero `MaxConnIdleTime`
lets the next health check close idle connections down to `MinConns` and
`MinIdleConns`.

**Migrating service files.** The legacy parsers accept execution and pool
settings in service definitions. Move those settings to the connection string
or Go options before switching to the new APIs. Only pgconn settings are valid
in a selected service. A key from the table causes an error when a physical
connection is opened, even if the string also supplies that key.

### Refresh and ownership

For pgconn settings, each physical connection resolves string > service > environment > defaults,
then validates the selected values. An explicitly empty value can override a
lower-priority value. For example, `sslmode=''` overrides `PGSSLMODE=verify-full`
and fails validation before dialing.

When migrating from legacy pgx, check environment files and container templates.
Unset optional variables to use their defaults. `Connect2` rejects an empty
value for any of the following variables unless the connection string or a
service supplies a higher-priority value.

| Setting | Environment variables that reject empty values |
| --- | --- |
| TLS | `PGSSLMODE`, `PGSSLCERTMODE`, `PGSSLNEGOTIATION`, `PGSSLCOMPRESSION` |
| Authentication and GSS | `PGCHANNELBINDING`, `PGGSSENCMODE`, `PGGSSDELEGATION` |
| Host selection | `PGTARGETSESSIONATTRS`, `PGLOADBALANCEHOSTS` |
| PostgreSQL protocol versions | `PGMINPROTOCOLVERSION`, `PGMAXPROTOCOLVERSION` |

Legacy pgx also rejects an empty `PGSSLCERTMODE` and ignores the other blank
variables in the table. The TLS version limits `PGSSLMINPROTOCOLVERSION` and
`PGSSLMAXPROTOCOLVERSION` accept empty values. Empty port positions select
the default port and an empty database name defaults to the user.

`Connect2` reads an explicit set of environment variables. For example,
`PGKRBSRVNAME` sets `krbsrvname`. Neither `keepalives` nor `replication` has a
libpq environment variable, so `PGKEEPALIVES` and `PGREPLICATION` are ignored.
Nonempty `PGREQUIREPEER`, `PGSSLCRL`, `PGSSLCRLDIR`, `PGGSSLIB`, and
`PGOAUTHCAFILE` request unsupported features and cause an input error.

A pool checkout or database/sql reuse keeps the existing session.
Replacement connections resolve environment/service
settings, password files, TLS files, and DNS again. DNS is invoked when each host
is reached, including the relaxed preference pass; OS/custom resolver caching
remains the resolver's responsibility. Password-file matches are captured for
all hosts at operation start; a password provider runs once per reached host
position and overrides both the string and password file. For password-file
matching, the default Unix socket directory uses `localhost`. Other socket
directories and abstract socket names match their literal host names.

Like libpq, `Connect2` ignores a password file that is not a regular file or, on
Unix, that group or others can access. libpq prints a warning. `Connect2` instead
adds the reason to the error if the server then rejects password authentication.
Legacy pgx does not check permissions, so run `chmod 600` on the file when
migrating.

Password-file matching and `PasswordProvider` use the logical host's configured
port. Each address returned by `LookupFunc` may override that port independently.
For an address attempt, `ConnectionInfo.Host` keeps the logical name while
`Port` and `Address` describe the destination passed to `DialFunc`.

Adapters copy slices and pointer-valued settings at construction. A provider is
a captured function, not frozen provider output: its closure and supplied services
must support concurrent use. TLS providers return exclusively owned material;
roots are cloned. TLS files and provider material are loaded for reached TLS
attempts. Existing connections retain their TLS/cancellation material when files
rotate. A provider can replace trust roots or client certificates, but cannot
weaken string-selected verification, change SNI policy, or enable a prohibited
transport. Additional verification extends built-in verification.

`sslcertmode=allow` (the default) lets the client send a certificate when the
server asks for one. `disable` skips client certificate files and ignores
provider-supplied client certificates. `require` checks that the server asked
for a certificate and the client sent one before accepting the connection.
This check does not establish that the server validated the certificate.

### Server certificate verification

When migrating from legacy pgx, check how your application selects trusted
roots. Legacy pgx can use Go's system roots implicitly. `Connect2` follows
libpq and requires a root source for `verify-ca` and `verify-full`.

- To use the system trust store, specify `sslmode=verify-full sslrootcert=system`.
  Setting `sslrootcert=system` alone also selects `verify-full`. An explicitly
  weaker mode, including `verify-ca`, is rejected.
- For either mode, set `sslrootcert` to a PEM file, install the default
  `~/.postgresql/root.crt` (`%APPDATA%\postgresql\root.crt` on Windows), or
  supply `TLSMaterial.RootCAs` through `TLSProvider`.

The connection checks for roots during TLS setup, after dialing. This lets a
provider choose roots for the selected address. Unix sockets skip TLS, so a
socket fallback can still succeed when a TCP dial fails and no roots are set.

### Hooks and pool admission

On a `pgx.ConnectOptions2` value named `opts`, use `opts.AfterConnect` for the
hook that receives a `*pgx.Conn`. Use `opts.ConnectOptions2.AfterConnect` for
the earlier hook that receives a `*pgconn.PgConn`. You can set both.

Hook order is network/TLS setup, authentication/startup, target selection,
application validation, low-level `AfterConnect`, pgx cache setup,
pgx `AfterConnect`, then pool admission. Validation rejects the entire logical
host, unless the address deadline expired first; wrapping/joining
`pgconn.ErrAbortConnect` stops selection. Initialization
errors stop the operation. Rejected/admission-failed connections are closed.
Callbacks receive contexts and must cooperate with cancellation.

The new pool's outer connection timeout spans creation through the pool's
`AfterConnect` hook. It defaults to two minutes. Explicit zero disables it.
Set it with `pgxpool.Options.ConnectTimeout`. The connection string's
`connect_timeout` controls the separate per-address timeout, which ends after
application validation.

Use the existing `GetPoolConnector` or `OpenDBFromPool` with a `New2` pool.
These adapters acquire/release through the pool; `OpenDBFromPool` sets database/sql's
idle count to zero and does not take ownership of the pool.

## Scheduler transitions

| Phase/result | New-path action |
| --- | --- |
| DNS failure or no addresses | Advance logical host |
| Dial failure / address deadline, including during target selection or application validation | Advance address, resetting the deadline for that position |
| SSLRequest `N`, mode `prefer` | Continue plaintext on that same socket |
| Invalid TLS mode or version range | Reject the input before dialing |
| TLS provider or file loading error | Close and stop |
| TLS handshake failure | Reconnect this address with plaintext if policy allows; otherwise stop |
| Startup `57P03`, before AuthenticationOk | Advance logical host, skipping its other addresses/transports |
| Other startup server errors, including `53300` / `28P01` | Retry another permitted transport on this address; stop when exhausted |
| Error after AuthenticationOk | Stop |
| Target mismatch or application rejection | Close and advance logical host |
| `prefer-standby` exhaustion | Repeat the entire host list with relaxed target selection and application validation |
| Application abort / initialization error | Close and stop |

Transport alternatives share one address-position deadline. Repeated identical
addresses at distinct positions get distinct deadlines. Negative/zero
`connect_timeout` means unlimited; positive values below two seconds become two.
The caller's context limits the entire operation. Cancellation uses the selected address,
including Unix socket fallbacks, and preserves TLS and variable-length keys.
`Hijack`/`Construct` preserve the connection's runtime settings and destination information.

## Capability matrix

| Capability | Status / boundary |
| --- | --- |
| URI and keyword syntax, aliases, duplicate keys, allowed keys | Supported; stricter new-path client-key validation |
| Multiple hosts, hostaddr, ports, lazy DNS, socket paths | Supported; Go resolver port overrides are an extension |
| Abstract Unix sockets | Supported on platforms where Go's Unix dialer supports `@` addresses |
| `load_balance_hosts=random` | Both logical hosts and addresses are shuffled |
| Target-session attributes | Supported; use startup statuses before issuing fallback queries |
| Password files | Per effective host/port/user/defaulted database; files with insecure Unix permissions are ignored, and authentication errors say so |
| TLS modes, direct TLS/ALPN, SNI, channel binding | Supported; direct TLS requires a compatible server (PostgreSQL 17+) |
| TLS protocol limits, PEM files, encrypted legacy PEM key hook | Supported; hook receives the connection context |
| Application-managed roots/certificates | TLS provider; policy is enforced independently of material |
| Trust / password / MD5 / SCRAM / SCRAM-PLUS / required-auth policy | Supported; required channel binding rejects non-binding authentication |
| OAuth | Token-provider authentication; no built-in discovery/device flow |
| GSS authentication | Existing registered GSS provider; selected logical host is used |
| Protocol 3.0/3.2 negotiation and message limits | Supported; reject duplicate/invalid negotiation and unrecognized options |
| `fallback_application_name`, explicit client encoding, service files | Supported; `PGSYSCONFDIR` fallback when the user service file is absent |
| Arbitrary startup GUCs | Use standard `options='-c name=value'`; no mutable RuntimeParams map |
| Compiled-in libpq defaults / system service directory | Go/platform defaults; no inferred libpq build paths |
| `client_encoding=auto` | Explicitly unsupported; supply encoding |
| TCP keepalives | The default dialer accepts `keepalives=1` (default) or `keepalives=0`. A custom `DialFunc` controls its own sockets. |
| Keepalive tuning / tcp_user_timeout / requirepeer | Unsupported string controls. Use a custom `DialFunc`. |
| Client certificates | All three `sslcertmode` values are supported |
| TLS compression and GSS encryption | Only `sslcompression=0` and `gssencmode=disable` are accepted |
| GSS delegation | Only `gssdelegation=0` is accepted. The registered GSS provider controls delegation. |
| CRL, key logging, engines, SSPI, SCRAM key options, LDAP services | Explicitly unsupported |
| OpenSSL certificate-name and key-format corner cases | Go crypto/x509 and crypto/tls semantics; not an OpenSSL emulation |

The capability matrix is intentionally narrower than libpq. Legacy APIs remain
available for applications needing customization the new constructors do not support.

## Translating legacy intent

| Legacy intent | New equivalent |
| --- | --- |
| Change Host/Port/User/Database | Change original connection-string inputs |
| Refresh password in BeforeConnect | PasswordProvider; avoid retaining resolved credentials |
| Refresh certificates in BeforeConnect | File paths or TLSProvider |
| Clear Fallbacks to pin one endpoint | Supply one host/address and an explicit transport policy; these are separate choices |
| Custom DialFunc/LookupFunc/handlers | Go options |
| Rewrite TLSConfig | TLSMaterial provider plus string verification/transport policy; arbitrary TLSConfig mutations are not automatically translated |
| Edit RuntimeParams | Standard `options` string or dedicated standard parameter |
| Parse once and ConnectConfig repeatedly | Retain string and captured options; call Connect2 for each physical connection |
| TraceConnectStart with ConnConfig | Reuse ConnectTracer; inspect Connect2String/Connect2Options for new-path inputs and ConnectionInfo for the selected endpoint |
| NewWithConfig / stdlib.OpenDB | New2 / OpenDB2 with a connection string and Go options |

Review configuration mutations and custom connect tracers when migrating.
Renaming calls mechanically does not preserve retry semantics or default-refresh
behavior.

## Validation and optional oracle

Normal Go protocol fixtures use `internal/pgmock.Connections`, controlled DNS,
and deterministic ordering. They require no database, C compiler, downloads, or
libpq. Run them with `go test ./pgconn -run '^TestConnect2'` (the optional oracle
skips without its environment variable). Integration tests use the existing
`PGX_TEST_*` variables and `DEVELOPMENT.md` lifecycle.

The C helper is an optional local developer tool for checking assumptions about
libpq behavior. It is not run automatically in CI. Local `go test ./...` and
`./test.sh` skip the comparison unless `PGX_TEST_LIBPQ_CONNECT2` points to a compiled
helper. It requires a C compiler and libpq 19.0 headers and libraries, and rejects
other linked versions:

```sh
cc -I"$(pg_config --includedir)" pgconn/testdata/connect2_oracle.c \
  -L"$(pg_config --libdir)" -Wl,-rpath,"$(pg_config --libdir)" -lpq \
  -o /tmp/pgx-connect2-oracle
PGX_TEST_LIBPQ_CONNECT2=/tmp/pgx-connect2-oracle \
  go test ./pgconn -run '^TestConnect2LibpqOracle$' -v -count=1
```

Six numeric-address fixtures compare connection success/failure and socket counts
for the transition table's central cases; they do not compare DNS behavior.
Baseline changes require rerunning and reviewing these comparisons; a newer
server version alone does not update the client baseline.
