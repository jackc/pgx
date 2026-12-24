package pgconn

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgproto3"
)

// ConnectionInfo is a snapshot of a connection candidate or selected destination.
// It contains no connection-string credentials and is not a configuration for reconnecting.
type ConnectionInfo struct {
	// Host is the logical host before address resolution.
	Host string
	// Port is the configured host port until an address is selected, then
	// includes any port override returned by LookupFunc for that address.
	Port             uint16
	Network, Address string
	User, Database   string
	// TLS is nil before a successful TLS handshake and for plaintext connections.
	// The state is a snapshot, but its nested slices and certificates are shared
	// with crypto/tls and must be treated as read-only.
	TLS *tls.ConnectionState
}

// ConnectionError identifies a failed phase and destination on the Connect2
// path. Err preserves errors.Is / errors.As, including server and context errors.
type ConnectionError struct {
	Info  ConnectionInfo
	Phase string
	Err   error
}

func (e *ConnectionError) Error() string {
	var destination string
	if e.Info.Address != "" {
		destination += " " + e.Info.Address
	}
	if e.Info.Host != "" {
		destination += " " + e.Info.Host
	}
	return fmt.Sprintf("connect%s (%s): %v", destination, e.Phase, e.Err)
}

func (e *ConnectionError) Unwrap() error { return e.Err }

// ErrAbortConnect, wrapped or joined with an application error, stops host
// selection when returned by ValidateConnect. Other validation errors reject
// the entire logical host and continue selection, unless connect_timeout expired
// during validation. Then selection continues with the host's next address.
var ErrAbortConnect = errors.New("connection selection aborted")

// TLSMaterial supplies application-managed trust roots and client certificates.
// Nil fields use the corresponding connection-string / file settings. Non-nil
// fields replace that material. Providers must return exclusively owned values.
// Verification policy, identity, SNI, and ALPN remain controlled by the string.
type TLSMaterial struct {
	RootCAs      *x509.CertPool
	Certificates []tls.Certificate
	// VerifyConnection extends (never replaces) the sslmode verification.
	VerifyConnection func(tls.ConnectionState) error
}

// ConnectionTracer observes one physical connection operation. Start's returned
// context reaches lookup, providers, dialing, and hooks. End receives the selected
// endpoint on success; errors contain phase and destination details on failure.
type ConnectionTracer interface {
	TraceConnectStart(context.Context) context.Context
	TraceConnectEnd(context.Context, ConnectionInfo, error)
}

// ConnectOptions2 supplies Go capabilities for Connect2. Zero means standard
// behavior. Values are captured on entry; callbacks must support concurrent
// calls when reused by a pool or connector, and honor the supplied context.
type ConnectOptions2 struct {
	ConnectionTracer ConnectionTracer
	// A custom DialFunc controls TCP keepalives itself.
	DialFunc                   DialFunc
	LookupFunc                 LookupFunc
	BuildFrontend              BuildFrontendFunc
	BuildContextWatcherHandler func(*PgConn) ctxwatch.Handler
	MaxProtocolMessageBodyLen  int
	ConnStringAllowedKeys      []string
	GetSSLPassword             GetSSLPasswordFunc
	// PasswordProvider overrides string and password-file passwords. It runs once
	// per reached logical host, with that host's effective user/database/port.
	PasswordProvider   func(context.Context, ConnectionInfo) (string, error)
	TLSProvider        func(context.Context, ConnectionInfo) (TLSMaterial, error)
	OAuthTokenProvider func(context.Context) (string, error)
	AfterNetConnect    func(context.Context, ConnectionInfo, net.Conn) (net.Conn, error)
	ValidateConnect    func(context.Context, *PgConn, ConnectionInfo) error
	AfterConnect       AfterConnectFunc
	OnNotice           NoticeHandler
	OnNotification     NotificationHandler
	OnPgError          PgErrorHandler
}

// Copy captures all mutable input fields. Callback closures and services retain
// their own synchronization obligations.
func (o ConnectOptions2) Copy() ConnectOptions2 {
	o.ConnStringAllowedKeys = slices.Clone(o.ConnStringAllowedKeys)
	return o
}

// ConnectionInfo returns a snapshot including the selected address and negotiated
// TLS state. Legacy connections also report their selected endpoint. The TLS
// state's nested slices and certificates must be treated as read-only.
func (c *PgConn) ConnectionInfo() ConnectionInfo {
	info := c.connectionInfo
	info.TLS = tlsConnectionState(c.negotiatedTLS)
	return info
}

func tlsConnectionState(conn *tls.Conn) *tls.ConnectionState {
	if conn == nil {
		return nil
	}
	state := conn.ConnectionState()
	if !state.HandshakeComplete {
		return nil
	}
	return &state
}

// Connect2 establishes a physical connection from fresh string, environment,
// service, credential, and TLS inputs. It uses logical-host / address / transport
// scheduling. No parsed configuration is retained for reuse. Legacy Connect and
// ConnectConfig retain their existing scheduler and mutable Config contract.
//
// No changes are planned, but this API is not yet covered by semantic version
// guarantees, to allow for improvements that require breaking changes.
func Connect2(ctx context.Context, connString string, opts ConnectOptions2) (conn *PgConn, err error) {
	opts = opts.Copy()
	if t := opts.ConnectionTracer; t != nil {
		ctx = t.TraceConnectStart(ctx)
		defer func() {
			var info ConnectionInfo
			if conn != nil {
				info = conn.ConnectionInfo()
			}
			t.TraceConnectEnd(ctx, info, err)
		}()
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	s, err := resolveConnectSettings(connString, opts)
	if err != nil {
		return nil, &ConnectionError{Phase: "input", Err: err}
	}
	return s.connect(ctx)
}

func (s *connectSettings) defaultDialer() *net.Dialer {
	d := makeDefaultDialer()
	if s.values["keepalives"] == "0" {
		d.KeepAlive = -1
	}
	return d
}

// A scheduler owns the state shared across all attempts of one Connect2 call.
type connectScheduler struct {
	*connectSettings
	dial     DialFunc
	lookup   LookupFunc
	rng      *mathrand.Rand
	failures []error
}

type retryAction uint8

const (
	stopConnecting retryAction = iota
	retryTransport
	nextAddress
	nextHost
)

// Each loop handles its own retry action and passes other results up.
type connectResult struct {
	conn  *PgConn
	err   error
	retry retryAction
}

func (s *connectSettings) connect(ctx context.Context) (*PgConn, error) {
	scheduler := connectScheduler{
		connectSettings: s,
		dial:            s.options.DialFunc,
		lookup:          s.options.LookupFunc,
		rng:             s.random,
	}
	if scheduler.dial == nil {
		scheduler.dial = s.defaultDialer().DialContext
	}
	if scheduler.lookup == nil {
		scheduler.lookup = makeDefaultResolver().LookupHost
	}

	// Keep the shuffled order and per-host passwords across preference passes.
	hosts := slices.Clone(s.hosts)
	if s.values["load_balance_hosts"] == "random" {
		if scheduler.rng == nil {
			var seed [32]byte
			_, _ = rand.Read(seed[:])
			scheduler.rng = mathrand.New(mathrand.NewChaCha8(seed))
		}
		scheduler.rng.Shuffle(len(hosts), func(i, j int) { hosts[i], hosts[j] = hosts[j], hosts[i] })
	}
	passes := 1
	if s.values["target_session_attrs"] == "prefer-standby" {
		passes = 2
	}
	for pass := range passes {
		for i := range hosts {
			if err := ctx.Err(); err != nil {
				return nil, errors.Join(append(scheduler.failures, err)...)
			}
			result := scheduler.connectHost(ctx, &hosts[i], pass)
			if result.retry != nextHost {
				return result.conn, result.err
			}
		}
	}
	return nil, errors.Join(scheduler.failures...)
}

func (s *connectScheduler) connectHost(ctx context.Context, h *logicalHost, pass int) connectResult {
	info := ConnectionInfo{Host: h.name, Port: h.port, User: s.values["user"], Database: s.values["database"]}
	network, addresses, err := s.resolveHost(ctx, h)
	if err != nil {
		s.failures = append(s.failures, &ConnectionError{Info: info, Phase: "resolve", Err: err})
		return connectResult{retry: nextHost}
	}
	if s.values["load_balance_hosts"] == "random" {
		addresses = slices.Clone(addresses)
		s.rng.Shuffle(len(addresses), func(i, j int) { addresses[i], addresses[j] = addresses[j], addresses[i] })
	}
	if s.options.PasswordProvider != nil && !h.passwordProvided {
		password, err := s.options.PasswordProvider(ctx, info)
		if err != nil {
			return connectResult{err: &ConnectionError{Info: info, Phase: "credentials", Err: err}}
		}
		h.password = password
		h.passwordProvided = true
	}

	info.Network = network
	for _, address := range addresses {
		info.Address = address
		result := s.connectAddress(ctx, h, info, pass)
		if result.retry != nextAddress {
			return result
		}
	}
	return connectResult{retry: nextHost}
}

func (s *connectScheduler) resolveHost(ctx context.Context, h *logicalHost) (network string, addresses []string, err error) {
	switch {
	case h.address != "":
		return "tcp", []string{h.address}, nil
	case isAbsolutePath(h.name) || strings.HasPrefix(h.name, "@"):
		return "unix", []string{h.name + "/.s.PGSQL." + strconv.Itoa(int(h.port))}, nil
	case isIPAddress(h.name):
		return "tcp", []string{h.name}, nil
	}
	addresses, err = s.lookup(ctx, h.name)
	if err == nil && len(addresses) == 0 {
		err = errors.New("resolver returned no addresses")
	}
	return "tcp", addresses, err
}

func (s *connectScheduler) connectAddress(ctx context.Context, h *logicalHost, info ConnectionInfo, pass int) connectResult {
	if info.Network == "tcp" {
		ip, port, err := splitLookupAddress(info.Address, h.port)
		if err != nil {
			s.failures = append(s.failures, &ConnectionError{Info: info, Phase: "resolve", Err: err})
			return connectResult{retry: nextAddress}
		}
		info.Port = port
		info.Address = net.JoinHostPort(ip, strconv.Itoa(int(port)))
	}

	// All transport alternatives at this address share one deadline.
	attemptCtx := ctx
	if s.timeout > 0 {
		var cancel context.CancelFunc
		attemptCtx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}
	for _, transport := range s.transports(info.Network) {
		conn, usedPlaintext, err := s.connectTransport(attemptCtx, h, info, transport)
		if err == nil {
			return s.finishConnect(ctx, attemptCtx, conn, pass)
		}
		s.failures = append(s.failures, err)
		if err := ctx.Err(); err != nil {
			return connectResult{err: errors.Join(append(s.failures, err)...)}
		}
		if attemptCtx.Err() != nil {
			return connectResult{retry: nextAddress}
		}

		action := retryAfterFailure(err, usedPlaintext)
		if action == stopConnecting {
			break
		}
		if action != retryTransport {
			return connectResult{retry: action}
		}
	}
	// Exhausting a transport fallback is terminal, even with more addresses.
	return connectResult{err: errors.Join(s.failures...)}
}

type transportMode uint8

const (
	plainTransport transportMode = iota
	tlsTransport
)

func (s *connectSettings) transports(network string) []transportMode {
	if network == "unix" {
		return []transportMode{plainTransport}
	}
	switch s.values["sslmode"] {
	case "disable":
		return []transportMode{plainTransport}
	case "allow":
		return []transportMode{plainTransport, tlsTransport}
	case "prefer":
		return []transportMode{tlsTransport, plainTransport}
	default:
		return []transportMode{tlsTransport}
	}
}

func retryAfterFailure(err error, usedPlaintext bool) retryAction {
	var ce *ConnectionError
	if !errors.As(err, &ce) {
		return stopConnecting
	}
	switch ce.Phase {
	case "dial":
		return nextAddress
	case "startup":
		var pe *PgError
		if !errors.As(err, &pe) {
			return stopConnecting
		}
		if pe.Code == "57P03" {
			return nextHost
		}
	case "tls-handshake":
		// Like a startup rejection, this may allow a transport fallback.
	default:
		return stopConnecting
	}
	// A rejected SSLRequest may already have fallen back on the same socket.
	if usedPlaintext {
		return stopConnecting
	}
	return retryTransport
}

func (s *connectScheduler) connectTransport(ctx context.Context, h *logicalHost, info ConnectionInfo, transport transportMode) (conn *PgConn, usedPlaintext bool, err error) {
	r := s.runtime(*h, s.dial)
	c := &connectOneConfig{info: info, allowPlaintext: s.values["sslmode"] == "prefer"}
	if transport == tlsTransport {
		c.tlsConfigFunc = func(ctx context.Context) (*tls.Config, error) {
			return s.tlsConfig(ctx, info)
		}
	}
	if hook := s.options.AfterNetConnect; hook != nil {
		r.AfterNetConnect = func(ctx context.Context, conn net.Conn) (net.Conn, error) {
			i := info
			if tc, ok := conn.(*tls.Conn); ok {
				i.TLS = tlsConnectionState(tc)
			}
			return hook(ctx, i, conn)
		}
	}
	conn, err = connectAttempt(ctx, r, c, false, nil)
	if err != nil && c.usedPassword {
		err = s.explainMissingPassword(err)
	}
	return conn, c.usedPlaintext, err
}

// explainMissingPassword adds the reason the password file was ignored to a
// server error that rejected password authentication. libpq prints a warning
// whenever it ignores the file, but a library should not write to stderr.
func (s *connectSettings) explainMissingPassword(err error) error {
	var ce *ConnectionError
	if s.passfileErr == nil || !errors.As(err, &ce) || ce.Phase != "startup" {
		return err
	}
	var pe *PgError
	if errors.As(ce.Err, &pe) {
		ce.Err = fmt.Errorf("%w (%w)", ce.Err, s.passfileErr)
	}
	return err
}

func (s *connectScheduler) finishConnect(callerCtx, ctx context.Context, conn *PgConn, pass int) connectResult {
	// Call before Close, which can itself run into the address deadline.
	retryAfterRejection := func() retryAction {
		if ctx.Err() != nil && callerCtx.Err() == nil {
			// The address deadline expired, so another address may still be accepted.
			return nextAddress
		}
		return nextHost
	}
	if err := s.validateTarget(ctx, conn, pass); err != nil {
		retry := retryAfterRejection()
		conn.Close(ctx)
		s.failures = append(s.failures, &ConnectionError{Info: conn.ConnectionInfo(), Phase: "target", Err: err})
		return connectResult{retry: retry}
	}
	if validate := s.options.ValidateConnect; validate != nil {
		if err := validate(ctx, conn, conn.ConnectionInfo()); err != nil {
			retry := retryAfterRejection()
			conn.Close(ctx)
			e := &ConnectionError{Info: conn.ConnectionInfo(), Phase: "validate", Err: err}
			if errors.Is(err, ErrAbortConnect) {
				return connectResult{err: e}
			}
			s.failures = append(s.failures, e)
			return connectResult{retry: retry}
		}
	}

	// AfterConnect runs only for the selected connection and aborts on error.
	// The address deadline no longer applies once a connection is selected.
	var err error
	if s.options.AfterConnect != nil {
		err = s.options.AfterConnect(callerCtx, conn)
	}
	if err == nil {
		err = callerCtx.Err()
	}
	if err == nil && (conn.IsClosed() || conn.IsBusy()) {
		err = errors.New("connection hook left connection closed or busy")
	}
	if err != nil {
		conn.Close(callerCtx)
		return connectResult{err: &ConnectionError{Info: conn.ConnectionInfo(), Phase: "after-connect", Err: err}}
	}
	conn.runtime.Password = ""
	conn.runtime.OAuthTokenProvider = nil
	conn.runtime.RuntimeParams = nil
	conn.runtime.AfterNetConnect = nil
	return connectResult{conn: conn}
}

func (s *connectSettings) runtime(h logicalHost, dial DialFunc) *connectionRuntime {
	o, v := s.options, s.values
	r := &connectionRuntime{
		Host:                       h.name,
		Port:                       h.port,
		User:                       v["user"],
		Database:                   v["database"],
		Password:                   h.password,
		DialFunc:                   dial,
		BuildFrontend:              o.BuildFrontend,
		BuildContextWatcherHandler: o.BuildContextWatcherHandler,
		MaxProtocolMessageBodyLen:  o.MaxProtocolMessageBodyLen,
		RuntimeParams:              map[string]string{},
		KerberosSrvName:            v["krbsrvname"],
		KerberosSpn:                v["krbspn"],
		SSLNegotiation:             v["sslnegotiation"],
		SSLCertMode:                v["sslcertmode"],
		MinProtocolVersion:         v["min_protocol_version"],
		MaxProtocolVersion:         v["max_protocol_version"],
		ChannelBinding:             v["channel_binding"],
		RequireAuth:                v["require_auth"],
		OnNotice:                   o.OnNotice,
		OnNotification:             o.OnNotification,
		OnPgError:                  o.OnPgError,
		OAuthTokenProvider:         o.OAuthTokenProvider,
	}
	if r.Host == "" {
		r.Host = h.address
	}
	for _, k := range []string{"application_name", "client_encoding", "options", "timezone"} {
		if val := v[k]; val != "" {
			r.RuntimeParams[k] = val
		}
	}
	if r.BuildFrontend == nil {
		r.BuildFrontend = pgproto3.NewFrontend
	}
	if r.BuildContextWatcherHandler == nil {
		r.BuildContextWatcherHandler = func(c *PgConn) ctxwatch.Handler { return &DeadlineContextWatcherHandler{Conn: c.conn} }
	}
	if r.OnPgError == nil {
		r.OnPgError = func(_ *PgConn, e *PgError) bool { return !strings.EqualFold(e.Severity, "FATAL") }
	}
	return r
}

func (s *connectSettings) validateTarget(ctx context.Context, c *PgConn, pass int) error {
	target := s.values["target_session_attrs"]
	if target == "any" || target == "prefer-standby" && pass == 1 {
		return nil
	}
	standby := c.ParameterStatus("in_hot_standby")
	if target == "read-write" || target == "read-only" {
		readOnly := c.ParameterStatus("default_transaction_read_only")
		if standby == "" || readOnly == "" {
			if target == "read-write" {
				return ValidateConnectTargetSessionAttrsReadWrite(ctx, c)
			}
			return ValidateConnectTargetSessionAttrsReadOnly(ctx, c)
		}
		ro := standby == "on" || readOnly == "on"
		if target == "read-write" && ro {
			return ErrReadOnlyConnection
		}
		if target == "read-only" && !ro {
			return ErrReadWriteConnection
		}
		return nil
	}
	if standby == "" {
		if target == "primary" {
			return ValidateConnectTargetSessionAttrsPrimary(ctx, c)
		}
		return ValidateConnectTargetSessionAttrsStandby(ctx, c)
	}
	if target == "primary" && standby == "on" {
		return ErrStandbyConnection
	}
	if target != "primary" && standby != "on" {
		return ErrPrimaryConnection
	}
	return nil
}
