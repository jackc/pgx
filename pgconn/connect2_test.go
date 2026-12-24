package pgconn

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/internal/pgmock"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func connect2TestEnv(t *testing.T) {
	t.Helper()
	for _, e := range os.Environ() {
		key, _, _ := strings.Cut(e, "=")
		if strings.HasPrefix(key, "PG") {
			t.Setenv(key, "")
			require.NoError(t, os.Unsetenv(key))
		}
	}
}

func connect2Fixture(t *testing.T, scripts ...pgmock.ConnectionScript) *pgmock.Connections {
	t.Helper()
	s := &pgmock.Connections{Scripts: scripts}
	t.Cleanup(func() { s.Close(); require.Empty(t, s.Errors) })
	return s
}

func connect2Server(messages ...pgproto3.BackendMessage) func(net.Conn) error {
	return func(c net.Conn) error {
		b := pgproto3.NewBackend(c, c)
		if _, err := b.ReceiveStartupMessage(); err != nil {
			return err
		}
		for _, m := range messages {
			b.Send(m)
		}
		if err := b.Flush(); err != nil {
			return err
		}
		// Rejected startup sockets may close without a Terminate frame. Drain
		// transport bytes instead of requiring another framed protocol message.
		_, err := io.Copy(io.Discard, c)
		if errors.Is(err, io.ErrClosedPipe) {
			return nil
		}
		return err
	}
}

func connect2OK(extra ...pgproto3.BackendMessage) func(net.Conn) error {
	msgs := []pgproto3.BackendMessage{&pgproto3.AuthenticationOk{}}
	msgs = append(msgs, extra...)
	msgs = append(msgs, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	return func(c net.Conn) error {
		b := pgproto3.NewBackend(c, c)
		if _, err := b.ReceiveStartupMessage(); err != nil {
			return err
		}
		for _, m := range msgs {
			b.Send(m)
		}
		if err := b.Flush(); err != nil {
			return err
		}
		for {
			if _, err := connect2Receive(b); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.ErrClosedPipe) {
					return nil
				}
				return err
			}
		}
	}
}

// connect2Receive returns the next message that is not a ping, answering any pings that precede it. SyncConn pings when
// the background reader is still running. That happens whenever a write takes longer than the slow write timer, which a
// loaded machine can cause at any time, so a script whose client calls SyncConn must always be prepared for a ping.
func connect2Receive(b *pgproto3.Backend) (pgproto3.FrontendMessage, error) {
	for {
		m, err := b.Receive()
		if err != nil {
			return nil, err
		}
		if q, ok := m.(*pgproto3.Query); !ok || q.String != "-- ping" {
			return m, nil
		}
		b.Send(&pgproto3.EmptyQueryResponse{})
		b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := b.Flush(); err != nil {
			return nil, err
		}
	}
}

func connect2Context(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestConnectionInfoLegacyFallbackPort(t *testing.T) {
	connect2TestEnv(t)
	for _, host := range []string{"192.0.2.2", "/tmp/pgx-test"} {
		t.Run(host, func(t *testing.T) {
			config, err := ParseConfig("host=192.0.2.1," + host + " port=5432,6543 user=test sslmode=disable")
			require.NoError(t, err)
			network, address := NetworkAddress(host, 6543)
			s := connect2Fixture(t,
				pgmock.ConnectionScript{Address: "192.0.2.1:5432"},
				pgmock.ConnectionScript{Network: network, Address: address, Run: connect2OK()},
			)
			config.DialFunc = s.Dial
			ctx := connect2Context(t)
			c, err := ConnectConfig(ctx, config)
			require.NoError(t, err)
			defer c.Close(ctx)
			info := c.ConnectionInfo()
			require.Equal(t, host, info.Host)
			require.Equal(t, address, info.Address)
			require.Equal(t, uint16(6543), info.Port)
			require.Equal(t, uint16(5432), config.Port)
		})
	}
}

func TestConnectionInfoLookupPort(t *testing.T) {
	connect2TestEnv(t)
	ctx := connect2Context(t)
	const input = "host=db.example port=5432 user=test dbname=test sslmode=disable"
	lookup := func(context.Context, string) ([]string, error) {
		return []string{"[2001:db8::1]:6543", "192.0.2.2"}, nil
	}
	var passwordInfo, networkInfo, validationInfo ConnectionInfo
	s := connect2Fixture(t, pgmock.ConnectionScript{Address: "[2001:db8::1]:6543", Run: connect2OK()})
	opts := ConnectOptions2{
		DialFunc:   s.Dial,
		LookupFunc: lookup,
		PasswordProvider: func(_ context.Context, info ConnectionInfo) (string, error) {
			passwordInfo = info
			return "", nil
		},
		AfterNetConnect: func(_ context.Context, info ConnectionInfo, c net.Conn) (net.Conn, error) {
			networkInfo = info
			return c, nil
		},
		ValidateConnect: func(_ context.Context, _ *PgConn, info ConnectionInfo) error {
			validationInfo = info
			return nil
		},
	}
	c, err := Connect2(ctx, input, opts)
	require.NoError(t, err)
	defer c.Close(ctx)
	info := c.ConnectionInfo()
	require.Equal(t, "db.example", info.Host)
	require.Equal(t, "[2001:db8::1]:6543", info.Address)
	require.Equal(t, uint16(6543), info.Port)
	require.Equal(t, info, networkInfo)
	require.Equal(t, info, validationInfo)
	require.Equal(t, uint16(5432), passwordInfo.Port)
	require.Empty(t, passwordInfo.Address)

	// The same lookup override must also be reflected by the legacy path.
	config, err := ParseConfig(input)
	require.NoError(t, err)
	config.LookupFunc = lookup
	config.DialFunc = connect2Fixture(t, pgmock.ConnectionScript{Address: info.Address, Run: connect2OK()}).Dial
	legacy, err := ConnectConfig(ctx, config)
	require.NoError(t, err)
	defer legacy.Close(ctx)
	require.Equal(t, info, legacy.ConnectionInfo())

	// A failed address's override must not leak into the next address.
	opts.DialFunc = connect2Fixture(t, pgmock.ConnectionScript{}, pgmock.ConnectionScript{Address: "192.0.2.2:5432", Run: connect2OK()}).Dial
	next, err := Connect2(ctx, input, opts)
	require.NoError(t, err)
	defer next.Close(ctx)
	require.Equal(t, uint16(5432), next.ConnectionInfo().Port)
	require.Equal(t, next.ConnectionInfo(), networkInfo)

	opts.DialFunc = connect2Fixture(t, pgmock.ConnectionScript{}, pgmock.ConnectionScript{}).Dial
	_, err = Connect2(ctx, input, opts)
	var ce *ConnectionError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, info, ce.Info)
}

func TestConnectDialErrorIgnoresConn(t *testing.T) {
	connect2TestEnv(t)
	refused := errors.New("refused")
	// Forwarding a concrete type, as in "return tls.Dial(...)", yields a non-nil
	// interface that holds a nil pointer.
	dial := func(context.Context, string, string) (net.Conn, error) {
		var c *tls.Conn
		return c, refused
	}
	const connString = "host=192.0.2.1 user=test sslmode=disable"
	t.Run("ConnectConfig", func(t *testing.T) {
		config, err := ParseConfig(connString)
		require.NoError(t, err)
		config.DialFunc = dial
		require.NotPanics(t, func() { _, err = ConnectConfig(connect2Context(t), config) })
		require.ErrorIs(t, err, refused)
	})
	t.Run("Connect2", func(t *testing.T) {
		var err error
		require.NotPanics(t, func() { _, err = Connect2(connect2Context(t), connString, ConnectOptions2{DialFunc: dial}) })
		require.ErrorIs(t, err, refused)
	})
}

func TestConnect2LazyHostsAndHostaddr(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Address: "192.0.2.1:5432", Run: connect2OK()})
	c, err := Connect2(connect2Context(t), "host=first,second hostaddr=192.0.2.1,192.0.2.2 user=test sslmode=disable", ConnectOptions2{DialFunc: s.Dial, LookupFunc: func(context.Context, string) ([]string, error) {
		t.Error("hostaddr performed DNS")
		return nil, errors.New("DNS")
	}})
	require.NoError(t, err)
	require.Equal(t, "first", c.ConnectionInfo().Host)
	require.Equal(t, "test", c.ConnectionInfo().Database)
	require.NoError(t, c.Close(context.Background()))
	require.Len(t, s.Calls, 1)
	s = connect2Fixture(t, pgmock.ConnectionScript{Run: connect2OK()})
	var lookups []string
	c, err = Connect2(connect2Context(t), "host=first,second user=test sslmode=disable", ConnectOptions2{DialFunc: s.Dial, LookupFunc: func(_ context.Context, host string) ([]string, error) {
		lookups = append(lookups, host)
		return []string{"192.0.2.1"}, nil
	}})
	require.NoError(t, err)
	c.Close(context.Background())
	require.Equal(t, []string{"first"}, lookups)
}

func TestConnect2IPv6Zone(t *testing.T) {
	connect2TestEnv(t)
	for _, input := range []string{
		"hostaddr=fe80::1%eth0 user=test sslmode=disable",
		"host=db.example hostaddr=fe80::1%eth0 user=test sslmode=disable",
		"host=fe80::1%eth0 user=test sslmode=disable",
		"postgres://test@/?hostaddr=fe80::1%25eth0&sslmode=disable",
	} {
		t.Run(input, func(t *testing.T) {
			ctx := connect2Context(t)
			s := connect2Fixture(t, pgmock.ConnectionScript{Address: "[fe80::1%eth0]:5432", Run: connect2OK()})
			c, err := Connect2(ctx, input, ConnectOptions2{DialFunc: s.Dial, LookupFunc: func(context.Context, string) ([]string, error) {
				t.Error("numeric address performed DNS")
				return nil, errors.New("DNS")
			}})
			require.NoError(t, err)
			require.NoError(t, c.Close(ctx))
		})
	}
}

func TestConnect2PreferRefusalUsesSameSocket(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
		b := pgproto3.NewBackend(c, c)
		m, err := b.ReceiveStartupMessage()
		if err != nil {
			return err
		}
		if _, ok := m.(*pgproto3.SSLRequest); !ok {
			return fmt.Errorf("expected SSLRequest, got %T", m)
		}
		if _, err = c.Write([]byte{'N'}); err != nil {
			return err
		}
		return connect2OK()(c)
	}})
	c, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=prefer sslrootcert=/missing", ConnectOptions2{DialFunc: s.Dial, TLSProvider: func(context.Context, ConnectionInfo) (TLSMaterial, error) {
		t.Fatal("TLS material loaded before server accepted TLS")
		return TLSMaterial{}, nil
	}})
	require.NoError(t, err)
	require.Nil(t, c.ConnectionInfo().TLS)
	c.Close(context.Background())
	require.Len(t, s.Calls, 1)
}

func TestConnect2FailureOrder(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t,
		pgmock.ConnectionScript{},
		pgmock.ConnectionScript{Run: connect2Server(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28P01", Message: "fixture"})},
	)
	_, err := Connect2(connect2Context(t), "host=missing,db,unused user=test sslmode=disable", ConnectOptions2{
		DialFunc: s.Dial,
		LookupFunc: func(_ context.Context, host string) ([]string, error) {
			if host == "missing" {
				return nil, errors.New("no such host")
			}
			require.Equal(t, "db", host)
			return []string{"192.0.2.1:bad", "192.0.2.2", "192.0.2.3"}, nil
		},
	})
	var joined interface{ Unwrap() []error }
	require.ErrorAs(t, err, &joined)
	type attempt struct{ phase, host, address string }
	var attempts []attempt
	for _, failure := range joined.Unwrap() {
		var ce *ConnectionError
		require.ErrorAs(t, failure, &ce)
		attempts = append(attempts, attempt{ce.Phase, ce.Info.Host, ce.Info.Address})
	}
	require.Equal(t, []attempt{
		{"resolve", "missing", ""},
		{"resolve", "db", "192.0.2.1:bad"},
		{"dial", "db", "192.0.2.2:5432"},
		{"startup", "db", "192.0.2.3:5432"},
	}, attempts)
}

func TestConnect2StartupTransitions(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		authOK     bool
		wantCalls  int
	}{
		{"cannot-connect", "57P03", false, 2}, {"too-many", "53300", false, 1}, {"password", "28P01", false, 1}, {"authenticated-cannot-connect", "57P03", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connect2TestEnv(t)
			var msgs []pgproto3.BackendMessage
			if tc.authOK {
				msgs = append(msgs, &pgproto3.AuthenticationOk{})
			}
			msgs = append(msgs, &pgproto3.ErrorResponse{Severity: "FATAL", Code: tc.code, Message: "fixture"})
			s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2Server(msgs...)}, pgmock.ConnectionScript{Address: "192.0.2.3:5432", Run: connect2OK()})
			c, err := Connect2(connect2Context(t), "host=first,second user=test sslmode=disable", ConnectOptions2{DialFunc: s.Dial, LookupFunc: func(_ context.Context, h string) ([]string, error) {
				if h == "first" {
					return []string{"192.0.2.1", "192.0.2.2"}, nil
				}
				return []string{"192.0.2.3"}, nil
			}})
			if tc.wantCalls == 2 {
				require.NoError(t, err)
				c.Close(context.Background())
			} else {
				var pe *PgError
				require.ErrorAs(t, err, &pe)
				require.Equal(t, tc.code, pe.Code)
			}
			require.Len(t, s.Calls, tc.wantCalls)
		})
	}
}

func TestConnect2ServerErrorDuringSASL(t *testing.T) {
	for _, tc := range []struct {
		mechanism, code string
		wantFailover    bool
	}{
		{"SCRAM-SHA-256", "57P03", true},
		{"OAUTHBEARER", "57P03", true},
		{"SCRAM-SHA-256", "28P01", false},
	} {
		t.Run(tc.mechanism+"/"+tc.code, func(t *testing.T) {
			connect2TestEnv(t)
			ctx := connect2Context(t)
			s := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
				b := pgproto3.NewBackend(c, c)
				b.SetAuthType(pgproto3.AuthTypeSASL)
				script := pgmock.Script{Steps: []pgmock.Step{
					pgmock.ExpectAnyMessage(&pgproto3.StartupMessage{}),
					pgmock.SendMessage(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{tc.mechanism}}),
					pgmock.ExpectAnyMessage(&pgproto3.SASLInitialResponse{}),
					pgmock.SendMessage(&pgproto3.ErrorResponse{Severity: "FATAL", Code: tc.code, Message: "fixture"}),
				}}
				return script.Run(b)
			}}, pgmock.ConnectionScript{Address: "192.0.2.2:5432", Run: connect2OK()})
			c, err := Connect2(ctx, "host=192.0.2.1,192.0.2.2 user=test sslmode=disable", ConnectOptions2{
				DialFunc:           s.Dial,
				OAuthTokenProvider: func(context.Context) (string, error) { return "test-token", nil },
			})
			if tc.wantFailover {
				require.NoError(t, err)
				defer c.Close(ctx)
				require.Equal(t, "192.0.2.2", c.ConnectionInfo().Host)
			} else {
				var pe *PgError
				require.ErrorAs(t, err, &pe)
				require.Equal(t, tc.code, pe.Code)
				require.Len(t, s.Calls, 1)
			}
		})
	}
}

func TestConnect2ProviderErrorDoesNotRetry(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2Server(
		&pgproto3.AuthenticationSASL{AuthMechanisms: []string{"OAUTHBEARER"}},
	)})
	providerErr := &PgError{Code: "57P03", Message: "token database unavailable"}
	_, err := Connect2(connect2Context(t), "host=192.0.2.1,192.0.2.2 user=test sslmode=allow", ConnectOptions2{
		DialFunc:           s.Dial,
		OAuthTokenProvider: func(context.Context) (string, error) { return "", providerErr },
	})
	require.ErrorIs(t, err, providerErr)
	require.Len(t, s.Calls, 1)
}

func TestConnect2AllowRetriesStartupErrorWithTLS(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2Server(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28P01", Message: "fixture"})}, pgmock.ConnectionScript{Run: func(c net.Conn) error {
		b := pgproto3.NewBackend(c, c)
		msg, err := b.ReceiveStartupMessage()
		if err != nil {
			return err
		}
		if _, ok := msg.(*pgproto3.SSLRequest); !ok {
			return fmt.Errorf("expected SSLRequest, got %T", msg)
		}
		_, err = c.Write([]byte{'N'})
		return err
	}})
	_, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=allow", ConnectOptions2{DialFunc: s.Dial})
	require.Error(t, err)
	require.Len(t, s.Calls, 2)
}

func TestConnect2TargetSkipsHostAndRelaxedPass(t *testing.T) {
	connect2TestEnv(t)
	primary := connect2OK(&pgproto3.ParameterStatus{Name: "in_hot_standby", Value: "off"})
	s := connect2Fixture(t, pgmock.ConnectionScript{Address: "192.0.2.1:5432", Run: primary}, pgmock.ConnectionScript{Address: "192.0.2.3:5432", Run: primary}, pgmock.ConnectionScript{Address: "192.0.2.1:5432", Run: primary}, pgmock.ConnectionScript{Address: "192.0.2.3:5432", Run: primary})
	var lookups, passwords, validated []string
	c, err := Connect2(connect2Context(t), "host=first,second user=test sslmode=disable target_session_attrs=prefer-standby", ConnectOptions2{DialFunc: s.Dial, LookupFunc: func(_ context.Context, h string) ([]string, error) {
		lookups = append(lookups, h)
		if h == "first" {
			return []string{"192.0.2.1", "192.0.2.2"}, nil
		}
		return []string{"192.0.2.3"}, nil
	}, PasswordProvider: func(_ context.Context, info ConnectionInfo) (string, error) {
		passwords = append(passwords, info.Host)
		return "", nil
	}, ValidateConnect: func(_ context.Context, _ *PgConn, i ConnectionInfo) error {
		validated = append(validated, i.Host)
		if i.Host == "first" {
			return errors.New("reject")
		}
		return nil
	}})
	require.NoError(t, err)
	c.Close(context.Background())
	require.Equal(t, []string{"first", "second", "first", "second"}, lookups)
	require.Equal(t, []string{"first", "second"}, passwords)
	require.Equal(t, []string{"first", "second"}, validated)
}

func TestConnect2TargetQueryDeadline(t *testing.T) {
	connect2TestEnv(t)
	// The first server reports no target statuses and never answers the fallback query.
	scripts := []pgmock.ConnectionScript{
		{Address: "192.0.2.1:5432", Run: connect2OK()},
		{Address: "192.0.2.2:5432", Run: connect2OK(
			&pgproto3.ParameterStatus{Name: "in_hot_standby", Value: "off"},
			&pgproto3.ParameterStatus{Name: "default_transaction_read_only", Value: "off"},
		)},
	}
	for _, tc := range []struct {
		name  string
		calls int
	}{{"address", 2}, {"caller", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := connect2Context(t)
			fixture := connect2Fixture(t, scripts...)
			s, err := resolveConnectSettings("host=test user=test sslmode=disable target_session_attrs=read-write", ConnectOptions2{
				DialFunc:   fixture.Dial,
				LookupFunc: func(context.Context, string) ([]string, error) { return []string{"192.0.2.1", "192.0.2.2"}, nil },
			})
			require.NoError(t, err)
			if tc.name == "address" {
				s.timeout = 250 * time.Millisecond
			} else {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
				defer cancel()
			}
			c, err := s.connect(ctx)
			if tc.name == "address" {
				require.NoError(t, err)
				require.Equal(t, "192.0.2.2:5432", c.ConnectionInfo().Address)
				require.NoError(t, c.Close(ctx))
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			require.Len(t, fixture.Calls, tc.calls)
		})
	}
}

func TestConnect2ValidateConnectDeadline(t *testing.T) {
	connect2TestEnv(t)
	waitForDeadline := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	rejected := errors.New("rejected")
	for _, tc := range []struct {
		name     string
		timeout  time.Duration
		validate func(context.Context) error
		calls    int
		wantErr  error
	}{
		{"address deadline", 250 * time.Millisecond, waitForDeadline, 2, nil},
		{"rejection", 5 * time.Second, func(context.Context) error { return rejected }, 1, rejected},
		{"abort after deadline", 250 * time.Millisecond, func(ctx context.Context) error {
			return errors.Join(waitForDeadline(ctx), ErrAbortConnect)
		}, 1, ErrAbortConnect},
		{"caller deadline", 0, waitForDeadline, 1, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := connect2Context(t)
			if tc.timeout == 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
				defer cancel()
			}
			fixture := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2OK()}, pgmock.ConnectionScript{Run: connect2OK()})
			s, err := resolveConnectSettings("host=test user=test sslmode=disable", ConnectOptions2{
				DialFunc:   fixture.Dial,
				LookupFunc: func(context.Context, string) ([]string, error) { return []string{"192.0.2.1", "192.0.2.2"}, nil },
				ValidateConnect: func(ctx context.Context, _ *PgConn, info ConnectionInfo) error {
					if info.Address == "192.0.2.1:5432" {
						return tc.validate(ctx)
					}
					return nil
				},
			})
			require.NoError(t, err)
			s.timeout = tc.timeout
			c, err := s.connect(ctx)
			if tc.wantErr == nil {
				require.NoError(t, err)
				require.Equal(t, "192.0.2.2:5432", c.ConnectionInfo().Address)
				require.NoError(t, c.Close(ctx))
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
			require.Len(t, fixture.Calls, tc.calls)
		})
	}
}

func TestConnect2AfterConnectDeadline(t *testing.T) {
	connect2TestEnv(t)
	const timeout = 250 * time.Millisecond
	connect := func(ctx context.Context, hook AfterConnectFunc) (*PgConn, error) {
		fixture := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2OK()})
		s, err := resolveConnectSettings("host=192.0.2.1 user=test sslmode=disable", ConnectOptions2{DialFunc: fixture.Dial, AfterConnect: hook})
		require.NoError(t, err)
		s.timeout = timeout
		return s.connect(ctx)
	}

	// The address deadline does not apply once the connection is selected.
	ctx := connect2Context(t)
	c, err := connect(ctx, func(hookCtx context.Context, _ *PgConn) error {
		time.Sleep(2 * timeout)
		return hookCtx.Err()
	})
	require.NoError(t, err)
	require.NoError(t, c.Close(ctx))

	// The caller's context still does.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	_, err = connect(ctx, func(context.Context, *PgConn) error { cancel(); return nil })
	require.ErrorIs(t, err, context.Canceled)
}

func TestConnect2RequiredChannelBindingRejectsTrustAndPassword(t *testing.T) {
	for _, m := range []pgproto3.BackendMessage{&pgproto3.AuthenticationOk{}, &pgproto3.AuthenticationCleartextPassword{}, &pgproto3.AuthenticationMD5Password{}} {
		t.Run(fmt.Sprintf("%T", m), func(t *testing.T) {
			connect2TestEnv(t)
			s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2Server(m)})
			_, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=disable channel_binding=require", ConnectOptions2{DialFunc: s.Dial})
			require.ErrorContains(t, err, "channel binding")
		})
	}
}

func TestConnect2FreshInputsAndCredentials(t *testing.T) {
	connect2TestEnv(t)
	dir := t.TempDir()
	service := filepath.Join(dir, "service")
	pass := filepath.Join(dir, "pass")
	write := func(host, password string) {
		require.NoError(t, os.WriteFile(service, []byte("[test]\nhost="+host+"\nuser=alice\nsslmode=disable\n"), 0o600))
		require.NoError(t, os.WriteFile(pass, []byte(host+":5432:alice:alice:"+password+"\n"), 0o600))
	}
	t.Setenv("PGSERVICEFILE", service)
	t.Setenv("PGSERVICE", "test")
	t.Setenv("PGPASSFILE", pass)
	for i := range 2 {
		host := fmt.Sprintf("192.0.2.%d", i+1)
		pw := fmt.Sprintf("password-%d", i)
		write(host, pw)
		s := connect2Fixture(t, pgmock.ConnectionScript{Address: net.JoinHostPort(host, "5432"), Run: func(c net.Conn) error {
			b := pgproto3.NewBackend(c, c)
			if _, err := b.ReceiveStartupMessage(); err != nil {
				return err
			}
			b.Send(&pgproto3.AuthenticationCleartextPassword{})
			if err := b.Flush(); err != nil {
				return err
			}
			m, err := b.Receive()
			if err != nil {
				return err
			}
			if p, ok := m.(*pgproto3.PasswordMessage); !ok || p.Password != pw {
				return errors.New("wrong password")
			}
			b.Send(&pgproto3.AuthenticationOk{})
			b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if err := b.Flush(); err != nil {
				return err
			}
			return pgmock.WaitForClose().Step(b)
		}})
		c, err := Connect2(connect2Context(t), "", ConnectOptions2{DialFunc: s.Dial})
		require.NoError(t, err)
		c.Close(context.Background())
	}
}

func TestConnect2PasswordFileSocketNames(t *testing.T) {
	connect2TestEnv(t)
	passfile := filepath.Join(t.TempDir(), "pgpass")
	const entries = "localhost:5432:alice:alice:local\n" +
		"/custom:5432:alice:alice:custom\n" +
		"@abstract:5432:alice:alice:abstract\n" +
		"192.0.2.1:5432:alice:alice:ip\n"
	require.NoError(t, os.WriteFile(passfile, []byte(entries), 0o600))
	t.Setenv("PGPASSFILE", passfile)

	s, err := resolveConnectSettings("user=alice host=/custom,@abstract,/other,,"+defaultHost(), ConnectOptions2{})
	require.NoError(t, err)
	var passwords []string
	for _, h := range s.hosts {
		passwords = append(passwords, h.password)
	}
	require.Equal(t, []string{"custom", "abstract", "", "local", "local"}, passwords)

	s, err = resolveConnectSettings("user=alice hostaddr=192.0.2.1", ConnectOptions2{})
	require.NoError(t, err)
	require.Equal(t, "ip", s.hosts[0].password)
}

func TestConnect2PasswordFilePerHost(t *testing.T) {
	connect2TestEnv(t)
	passfile := filepath.Join(t.TempDir(), "pgpass")
	const entries = "db-primary:5432:app:app:primary-secret\n" +
		"db-replica:5432:app:app:replica-secret\n"
	require.NoError(t, os.WriteFile(passfile, []byte(entries), 0o600))
	t.Setenv("PGPASSFILE", passfile)
	server := func(password, standby string) func(net.Conn) error {
		return func(c net.Conn) error {
			script := pgmock.Script{Steps: []pgmock.Step{
				pgmock.ExpectAnyMessage(&pgproto3.StartupMessage{}),
				pgmock.SendMessage(&pgproto3.AuthenticationCleartextPassword{}),
				pgmock.ExpectMessage(&pgproto3.PasswordMessage{Password: password}),
				pgmock.SendMessage(&pgproto3.AuthenticationOk{}),
				pgmock.SendMessage(&pgproto3.ParameterStatus{Name: "in_hot_standby", Value: standby}),
				pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
				pgmock.WaitForClose(),
			}}
			return script.Run(pgproto3.NewBackend(c, c))
		}
	}
	s := connect2Fixture(t,
		pgmock.ConnectionScript{Address: "192.0.2.1:5432", Run: server("primary-secret", "off")},
		pgmock.ConnectionScript{Address: "192.0.2.2:5432", Run: server("replica-secret", "on")},
	)
	addresses := map[string]string{"db-primary": "192.0.2.1", "db-replica": "192.0.2.2"}
	c, err := Connect2(connect2Context(t), "host=db-primary,db-replica user=app sslmode=disable target_session_attrs=standby", ConnectOptions2{
		DialFunc:   s.Dial,
		LookupFunc: func(_ context.Context, host string) ([]string, error) { return []string{addresses[host]}, nil },
	})
	require.NoError(t, err)
	require.Equal(t, "db-replica", c.ConnectionInfo().Host)
	c.Close(context.Background())
}

func TestConnect2IgnoredPasswordFile(t *testing.T) {
	connect2TestEnv(t)
	dir := t.TempDir()
	secure := filepath.Join(dir, "secure")
	require.NoError(t, os.WriteFile(secure, []byte("other:5432:test:test:file-secret\n"), 0o600))
	missing := filepath.Join(dir, "missing")

	rejection := &pgproto3.ErrorResponse{Severity: "FATAL", Code: "28P01", Message: "fixture"}
	rejectPassword := func(request pgproto3.BackendMessage, authType uint32, reply ...pgproto3.BackendMessage) func(net.Conn) error {
		return func(c net.Conn) error {
			b := pgproto3.NewBackend(c, c)
			if _, err := b.ReceiveStartupMessage(); err != nil {
				return err
			}
			b.Send(request)
			if err := b.Flush(); err != nil {
				return err
			}
			if err := b.SetAuthType(authType); err != nil {
				return err
			}
			if _, err := b.Receive(); err != nil {
				return err
			}
			for _, m := range reply {
				b.Send(m)
			}
			return b.Flush()
		}
	}
	cleartext := rejectPassword(&pgproto3.AuthenticationCleartextPassword{}, pgproto3.AuthTypeCleartextPassword, rejection)

	for _, tc := range []struct {
		name, passfile, extra string
		run                   func(net.Conn) error
		provider              func(context.Context, ConnectionInfo) (string, error)
		wantReason            string
	}{
		{name: "cleartext", passfile: dir, run: cleartext, wantReason: "not a regular file"},
		{
			name: "md5", passfile: dir, wantReason: "not a regular file",
			run: rejectPassword(&pgproto3.AuthenticationMD5Password{}, pgproto3.AuthTypeMD5Password, rejection),
		},
		{
			name: "scram", passfile: dir, wantReason: "not a regular file",
			run: rejectPassword(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{"SCRAM-SHA-256"}}, pgproto3.AuthTypeSASL, rejection),
		},
		{name: "missing file", passfile: missing, run: cleartext},
		{name: "no matching entry", passfile: secure, run: cleartext},
		{name: "explicit password", passfile: dir, extra: " password=wrong", run: cleartext},
		{
			name: "password provider", passfile: dir, run: cleartext,
			provider: func(context.Context, ConnectionInfo) (string, error) { return "wrong", nil },
		},
		{name: "password not requested", passfile: dir, run: connect2Server(rejection)},
		{
			name: "rejected after authentication", passfile: dir,
			run: rejectPassword(&pgproto3.AuthenticationCleartextPassword{}, pgproto3.AuthTypeCleartextPassword, &pgproto3.AuthenticationOk{}, rejection),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := connect2Fixture(t, pgmock.ConnectionScript{Run: tc.run})
			_, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=disable passfile='"+filepath.ToSlash(tc.passfile)+"'"+tc.extra, ConnectOptions2{
				DialFunc: s.Dial, PasswordProvider: tc.provider,
			})
			var pe *PgError
			require.ErrorAs(t, err, &pe)
			require.Equal(t, "28P01", pe.Code)
			if tc.wantReason == "" {
				require.NotContains(t, err.Error(), "password file")
			} else {
				require.ErrorContains(t, err, fmt.Sprintf("password file %q ignored: %s", filepath.ToSlash(tc.passfile), tc.wantReason))
			}
		})
	}

	t.Run("password not needed", func(t *testing.T) {
		s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2OK()})
		c, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=disable passfile='"+filepath.ToSlash(dir)+"'", ConnectOptions2{DialFunc: s.Dial})
		require.NoError(t, err)
		c.Close(context.Background())
	})

	t.Run("insecure permissions", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("Windows does not check password file permissions")
		}
		insecure := filepath.Join(dir, "insecure")
		require.NoError(t, os.WriteFile(insecure, []byte("*:*:*:*:file-secret\n"), 0o600))
		require.NoError(t, os.Chmod(insecure, 0o644))
		s := connect2Fixture(t, pgmock.ConnectionScript{Run: cleartext})
		_, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=disable passfile="+insecure, ConnectOptions2{DialFunc: s.Dial})
		require.ErrorContains(t, err, fmt.Sprintf("password file %q ignored: group or world access; permissions should be 0600 or less", insecure))
		require.NotContains(t, err.Error(), "file-secret")
	})
}

func TestConnect2EmptySettings(t *testing.T) {
	connect2TestEnv(t)
	for _, tc := range []struct{ key, env, valid string }{
		{"sslmode", "PGSSLMODE", "require"},
		{"sslcertmode", "PGSSLCERTMODE", "allow"},
		{"sslnegotiation", "PGSSLNEGOTIATION", "postgres"},
		{"channel_binding", "PGCHANNELBINDING", "prefer"},
		{"target_session_attrs", "PGTARGETSESSIONATTRS", "any"},
		{"load_balance_hosts", "PGLOADBALANCEHOSTS", "disable"},
		{"min_protocol_version", "PGMINPROTOCOLVERSION", "3.0"},
		{"max_protocol_version", "PGMAXPROTOCOLVERSION", "3.2"},
		{"gssencmode", "PGGSSENCMODE", "disable"},
		{"gssdelegation", "PGGSSDELEGATION", "0"},
		{"sslcompression", "PGSSLCOMPRESSION", "0"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			service := filepath.Join(t.TempDir(), "pg_service.conf")
			require.NoError(t, os.WriteFile(service, []byte("[empty]\n"+tc.key+"=\n[valid]\n"+tc.key+"="+tc.valid+"\n"), 0o600))
			t.Setenv("PGSERVICEFILE", service)
			t.Setenv(tc.env, tc.valid)
			for _, input := range []string{tc.key + "=''", "postgresql:///?" + tc.key + "=", "service=empty"} {
				_, err := resolveConnectSettings(input, ConnectOptions2{})
				require.ErrorContains(t, err, tc.key, input)
			}

			t.Setenv(tc.env, "")
			_, err := resolveConnectSettings("", ConnectOptions2{})
			require.ErrorContains(t, err, tc.key)
			for _, input := range []string{"service=valid", "service=empty " + tc.key + "=" + tc.valid} {
				s, err := resolveConnectSettings(input, ConnectOptions2{})
				require.NoError(t, err)
				require.Equal(t, tc.valid, s.values[tc.key])
			}
		})
	}

	// Other parameters permit empty values, including positional port defaults.
	s, err := resolveConnectSettings("user=test dbname='' host=a,b port=,6543 sslsni='' require_auth='' ssl_max_protocol_version=''", ConnectOptions2{})
	require.NoError(t, err)
	require.Equal(t, "test", s.values["database"])
	require.Equal(t, defaultPort, strconv.Itoa(int(s.hosts[0].port)))
	require.EqualValues(t, 6543, s.hosts[1].port)
	require.Empty(t, s.values["sslsni"])
}

func TestConnect2EnvironmentMappings(t *testing.T) {
	connect2TestEnv(t)
	// These connection parameters have no libpq environment variable.
	for _, name := range []string{
		"PGKEEPALIVES", "PGKEEPALIVESIDLE", "PGKEEPALIVESINTERVAL", "PGKEEPALIVESCOUNT",
		"PGTCPUSERTIMEOUT", "PGSSLKEYLOGFILE", "PGREPLICATION", "PGREQUIREPASS",
		"PGSCRAMCLIENTKEY", "PGSCRAMSERVERKEY", "PGOAUTHISSUER", "PGOAUTHCLIENTID",
		"PGOAUTHCLIENTSECRET", "PGOAUTHSCOPE",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "unrelated")
			_, err := resolveConnectSettings("user=test", ConnectOptions2{})
			require.NoError(t, err)
		})
	}

	for name, key := range map[string]string{
		"PGREQUIREPEER": "requirepeer",
		"PGSSLCRL":      "sslcrl",
		"PGSSLCRLDIR":   "sslcrldir",
		"PGGSSLIB":      "gsslib",
		"PGOAUTHCAFILE": "oauth_ca_file",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "requested")
			_, err := resolveConnectSettings("user=test", ConnectOptions2{})
			require.EqualError(t, err, fmt.Sprintf("unsupported connection parameter %q", key))
			t.Setenv(name, "")
			_, err = resolveConnectSettings("user=test", ConnectOptions2{})
			require.NoError(t, err)
		})
	}

	t.Setenv("PGKRBSRVNAME", "custom")
	s, err := resolveConnectSettings("user=test", ConnectOptions2{})
	require.NoError(t, err)
	require.Equal(t, "custom", s.values["krbsrvname"])
}

func TestConnect2Keepalives(t *testing.T) {
	connect2TestEnv(t)
	for _, input := range []string{"", "keepalives=1", "keepalives=0"} {
		s, err := resolveConnectSettings(input, ConnectOptions2{})
		require.NoError(t, err)
		require.Equal(t, input == "keepalives=0", s.defaultDialer().KeepAlive < 0, input)
	}
}

func TestConnect2TransportSettings(t *testing.T) {
	connect2TestEnv(t)
	t.Setenv("PGGSSENCMODE", "disable")
	t.Setenv("PGGSSDELEGATION", "0")
	t.Setenv("PGSSLCOMPRESSION", "0")
	t.Setenv("PGSSLCERTMODE", "allow")
	ctx := connect2Context(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2OK()})
	c, err := Connect2(ctx, "host=192.0.2.1 user=test sslmode=disable keepalives=1", ConnectOptions2{DialFunc: s.Dial})
	require.NoError(t, err)
	c.Close(ctx)

	for _, input := range []string{"sslcertmode=invalid", "gssencmode=require", "gssencmode=prefer", "gssdelegation=1", "sslcompression=1"} {
		_, err := resolveConnectSettings(input, ConnectOptions2{})
		require.Error(t, err, input)
	}
	t.Setenv("PGGSSENCMODE", "require")
	_, err = resolveConnectSettings("user=test", ConnectOptions2{})
	require.ErrorContains(t, err, "gssencmode")
	_, err = resolveConnectSettings("gssencmode=disable sslcompression=0", ConnectOptions2{})
	require.NoError(t, err)
	t.Setenv("PGGSSENCMODE", "disable")
	t.Setenv("PGGSSDELEGATION", "1")
	_, err = resolveConnectSettings("user=test", ConnectOptions2{})
	require.ErrorContains(t, err, "gssdelegation")
	_, err = resolveConnectSettings("gssdelegation=0", ConnectOptions2{})
	require.NoError(t, err)
}

func TestConnect2RequireClientCertificateWithoutTLS(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2OK()})
	_, err := Connect2(connect2Context(t), "host=192.0.2.1,192.0.2.2 user=test sslmode=allow sslcertmode=require", ConnectOptions2{
		DialFunc: s.Dial,
		ValidateConnect: func(context.Context, *PgConn, ConnectionInfo) error {
			t.Fatal("accepted a connection without the required client certificate")
			return nil
		},
	})
	require.ErrorContains(t, err, "server did not request an SSL certificate")
	require.Len(t, s.Calls, 1)
}

func TestConnectionErrorFormatting(t *testing.T) {
	cause := errors.New("failed")
	for _, tc := range []struct {
		info  ConnectionInfo
		phase string
		want  string
	}{
		{ConnectionInfo{}, "input", "connect (input): failed"},
		{ConnectionInfo{Host: "db"}, "resolve", "connect db (resolve): failed"},
		{ConnectionInfo{Address: "192.0.2.1:5432"}, "dial", "connect 192.0.2.1:5432 (dial): failed"},
		{ConnectionInfo{Host: "db", Address: "192.0.2.1:5432"}, "dial", "connect 192.0.2.1:5432 db (dial): failed"},
	} {
		err := &ConnectionError{Info: tc.info, Phase: tc.phase, Err: cause}
		require.EqualError(t, err, tc.want)
		require.ErrorIs(t, err, cause)
	}
}

func TestConnect2UnknownKeyDiagnostics(t *testing.T) {
	connect2TestEnv(t)
	for _, input := range []string{"search_path=private", "postgresql:///?search_path=private"} {
		for _, allowed := range [][]string{nil, {"search_path"}, {}} {
			_, err := Connect2(t.Context(), input, ConnectOptions2{ConnStringAllowedKeys: allowed})
			if allowed != nil && len(allowed) == 0 {
				require.ErrorContains(t, err, `key "search_path" is not in ConnStringAllowedKeys`)
			} else {
				require.ErrorContains(t, err, `unknown connection parameter "search_path"`)
				require.ErrorContains(t, err, "use options for server settings")
				require.NotContains(t, err.Error(), "ConnStringAllowedKeys")
			}
			require.NotContains(t, err.Error(), "private")
		}
	}
	_, err := Connect2(t.Context(), "keepalives_idle=5", ConnectOptions2{})
	require.ErrorContains(t, err, `unsupported connection parameter "keepalives_idle"`)
}

func TestConnect2InputValidationBeforeIO(t *testing.T) {
	connect2TestEnv(t)
	for _, input := range []string{"service=missing search_path=secret", "host=a hostaddr=192.0.2.1,192.0.2.2", "hostaddr=not-an-ip", "hostaddr=fe80::1%", "hostaddr=192.0.2.1%eth0", "sslmode=invalid", "sslnegotiation=invalid", "sslnegotiation=direct sslmode=prefer", "sslrootcert=system sslmode=require", "keepalives=invalid"} {
		t.Run(input, func(t *testing.T) {
			_, err := Connect2(connect2Context(t), input, ConnectOptions2{DialFunc: func(context.Context, string, string) (net.Conn, error) {
				t.Error("dial before validation")
				return nil, errors.New("dial")
			}})
			require.Error(t, err)
		})
	}
	_, err := Connect2(connect2Context(t), "servicefile=/missing service=test", ConnectOptions2{ConnStringAllowedKeys: []string{}})
	require.ErrorContains(t, err, "ConnStringAllowedKeys")
	s, err := resolveConnectSettings("user=test connect_timeout=-1", ConnectOptions2{})
	require.NoError(t, err)
	require.Zero(t, s.timeout)
}

func TestConnect2NotificationHandlerAndHijack(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
		backend := pgproto3.NewBackend(c, c)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			return err
		}
		backend.Send(&pgproto3.AuthenticationOk{})
		backend.Send(&pgproto3.NotificationResponse{PID: 42, Channel: "setup", Payload: "hello"})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := backend.Flush(); err != nil {
			return err
		}
		if _, err := connect2Receive(backend); err != nil {
			return err
		}
		backend.Send(&pgproto3.NotificationResponse{PID: 42, Channel: "setup", Payload: "after hijack"})
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("NOTIFY")})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := backend.Flush(); err != nil {
			return err
		}
		return pgmock.WaitForClose().Step(backend)
	}})
	var got []*Notification
	c, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=disable", ConnectOptions2{
		DialFunc:       s.Dial,
		OnNotification: func(_ *PgConn, n *Notification) { got = append(got, n) },
	})
	require.NoError(t, err)
	require.NoError(t, c.SyncConn(context.Background()))
	hc, err := c.Hijack()
	require.NoError(t, err)
	require.Nil(t, hc.Config)
	rebuilt, err := Construct(hc)
	require.NoError(t, err)
	require.Equal(t, c.ConnectionInfo(), rebuilt.ConnectionInfo())
	require.Len(t, got, 1)
	require.Equal(t, "hello", got[0].Payload)
	_, err = rebuilt.Exec(connect2Context(t), "notify setup, 'after hijack'").ReadAll()
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "after hijack", got[1].Payload)
	rebuilt.Close(context.Background())
}

func TestConnect2SelectedSocketCancellation(t *testing.T) {
	connect2TestEnv(t)
	expected := "/second/.s.PGSQL.5432"
	s := connect2Fixture(t, pgmock.ConnectionScript{Address: "/first/.s.PGSQL.5432"}, pgmock.ConnectionScript{Address: expected, Run: connect2OK(&pgproto3.BackendKeyData{ProcessID: 123, SecretKey: []byte{1, 2, 3, 4}})}, pgmock.ConnectionScript{Address: expected, Run: func(c net.Conn) error {
		b := pgproto3.NewBackend(c, c)
		m, err := b.ReceiveStartupMessage()
		if err != nil {
			return err
		}
		cancel, ok := m.(*pgproto3.CancelRequest)
		if !ok || cancel.ProcessID != 123 {
			return fmt.Errorf("invalid cancellation %v", m)
		}
		return nil
	}})
	ctx := connect2Context(t)
	c, err := Connect2(ctx, "host=/first,/second user=test sslmode=disable", ConnectOptions2{DialFunc: s.Dial})
	require.NoError(t, err)
	require.NoError(t, c.CancelRequest(ctx))
	c.Close(ctx)
	require.Len(t, s.Calls, 3)
}

func TestConnect2DeadlinePositionsAndTransports(t *testing.T) {
	connect2TestEnv(t)
	// Separate address positions can get identical deadline timestamps on a
	// coarse clock. Check the lifetime of each timeout context directly.
	var attempts []context.Context
	var scripts []pgmock.ConnectionScript
	scripts = append(scripts, pgmock.ConnectionScript{}, pgmock.ConnectionScript{Run: func(c net.Conn) error {
		b := pgproto3.NewBackend(c, c)
		_, err := b.ReceiveStartupMessage()
		if err != nil {
			return err
		}
		_, err = c.Write([]byte{'S'})
		return err
	}}, pgmock.ConnectionScript{Run: connect2OK()})
	s := connect2Fixture(t, scripts...)
	c, err := Connect2(connect2Context(t), "host=test user=test sslmode=prefer connect_timeout=2", ConnectOptions2{
		LookupFunc: func(context.Context, string) ([]string, error) {
			return []string{"192.0.2.1", "192.0.2.1"}, nil
		},
		DialFunc: func(ctx context.Context, network, address string) (net.Conn, error) {
			_, ok := ctx.Deadline()
			require.True(t, ok)
			if len(attempts) == 1 {
				require.ErrorIs(t, attempts[0].Err(), context.Canceled)
			}
			attempts = append(attempts, ctx)
			return s.Dial(ctx, network, address)
		},
	})
	require.NoError(t, err)
	c.Close(context.Background())
	require.Len(t, attempts, 3)
	require.NotSame(t, attempts[0], attempts[1])
	require.Same(t, attempts[1], attempts[2], "TLS and plaintext share the second address timeout")
}

func TestConnect2ProtocolDowngrade(t *testing.T) {
	connect2TestEnv(t)
	ctx := connect2Context(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2Server(
		&pgproto3.NegotiateProtocolVersion{NewestMinorProtocol: pgproto3.ProtocolVersion30},
		&pgproto3.AuthenticationOk{},
		&pgproto3.ReadyForQuery{TxStatus: 'I'},
	)})
	c, err := Connect2(ctx, "host=192.0.2.1 user=test sslmode=disable max_protocol_version=3.2", ConnectOptions2{DialFunc: s.Dial})
	require.NoError(t, err)
	defer c.Close(ctx)
	require.EqualValues(t, pgproto3.ProtocolVersion30, c.ProtocolVersion())
}

func TestConnect2OAuthAndProtocolValidation(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
		b := pgproto3.NewBackend(c, c)
		if _, err := b.ReceiveStartupMessage(); err != nil {
			return err
		}
		b.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{"OAUTHBEARER"}})
		if err := b.Flush(); err != nil {
			return err
		}
		b.SetAuthType(pgproto3.AuthTypeSASL)
		if _, err := b.Receive(); err != nil {
			return err
		}
		b.Send(&pgproto3.AuthenticationOk{})
		b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := b.Flush(); err != nil {
			return err
		}
		return pgmock.WaitForClose().Step(b)
	}})
	c, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=disable require_auth=oauth", ConnectOptions2{DialFunc: s.Dial, OAuthTokenProvider: func(context.Context) (string, error) { return "test-token", nil }})
	require.NoError(t, err)
	c.Close(context.Background())
	for _, messages := range [][]pgproto3.BackendMessage{
		{&pgproto3.ReadyForQuery{TxStatus: 'I'}},
		{&pgproto3.NegotiateProtocolVersion{NewestMinorProtocol: 99}},
		{&pgproto3.NegotiateProtocolVersion{NewestMinorProtocol: pgproto3.ProtocolVersion30, UnrecognizedOptions: []string{"unexpected"}}},
		{&pgproto3.NegotiateProtocolVersion{NewestMinorProtocol: pgproto3.ProtocolVersion30}, &pgproto3.NegotiateProtocolVersion{NewestMinorProtocol: pgproto3.ProtocolVersion30}},
	} {
		s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2Server(messages...)})
		_, err := Connect2(connect2Context(t), "host=192.0.2.1 user=test sslmode=disable max_protocol_version=3.2", ConnectOptions2{DialFunc: s.Dial})
		require.Error(t, err)
	}
}

func TestConnect2ApplicationAbortAndContext(t *testing.T) {
	connect2TestEnv(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: connect2OK()})
	_, err := Connect2(connect2Context(t), "host=192.0.2.1,192.0.2.2 user=test sslmode=disable", ConnectOptions2{DialFunc: s.Dial, ValidateConnect: func(context.Context, *PgConn, ConnectionInfo) error { return fmt.Errorf("policy: %w", ErrAbortConnect) }})
	require.ErrorIs(t, err, ErrAbortConnect)
	require.Len(t, s.Calls, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = Connect2(ctx, "host=192.0.2.1 user=test", ConnectOptions2{DialFunc: func(context.Context, string, string) (net.Conn, error) {
		t.Fatal("dial with cancelled context")
		return nil, nil
	}})
	require.ErrorIs(t, err, context.Canceled)
	_, err = Connect2(context.Background(), "user=''", ConnectOptions2{ConnStringAllowedKeys: []string{}})
	require.ErrorContains(t, err, "ConnStringAllowedKeys")
}

func TestConnect2DeterministicHostAndAddressBalancing(t *testing.T) {
	connect2TestEnv(t)
	var seed [32]byte
	seed[0] = 42
	s, err := resolveConnectSettings("host=a,b,c user=test sslmode=disable load_balance_hosts=random", ConnectOptions2{})
	require.NoError(t, err)
	s.random = mathrand.New(mathrand.NewChaCha8(seed))
	expectedRandom := mathrand.New(mathrand.NewChaCha8(seed))
	names := []string{"a", "b", "c"}
	expectedRandom.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
	var expected, actual []string
	for _, name := range names {
		addresses := []string{name + "-1", name + "-2"}
		expectedRandom.Shuffle(len(addresses), func(i, j int) { addresses[i], addresses[j] = addresses[j], addresses[i] })
		for _, addr := range addresses {
			expected = append(expected, addr+":5432")
		}
	}
	s.options.LookupFunc = func(_ context.Context, name string) ([]string, error) { return []string{name + "-1", name + "-2"}, nil }
	s.options.DialFunc = func(_ context.Context, _, address string) (net.Conn, error) {
		actual = append(actual, address)
		return nil, errors.New("fixture")
	}
	_, err = s.connect(connect2Context(t))
	require.Error(t, err)
	require.Equal(t, expected, actual)
}

func TestConnect2LegacyFallbackEditsRemainExplicit(t *testing.T) {
	connect2TestEnv(t)
	config, err := ParseConfig("host=first,second user=test sslmode=disable")
	require.NoError(t, err)
	copied := config.Copy()
	copied.Fallbacks = nil
	var resolved []string
	copied.LookupFunc = func(_ context.Context, name string) ([]string, error) {
		resolved = append(resolved, name)
		return []string{"192.0.2.1"}, nil
	}
	calls := 0
	copied.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		calls++
		return nil, errors.New("unavailable")
	}
	_, err = ConnectConfig(connect2Context(t), copied)
	require.Error(t, err)
	require.Equal(t, []string{"first"}, resolved)
	require.Equal(t, 1, calls)
	require.Len(t, config.Fallbacks, 1)
}

func TestConnect2InputErrorsDoNotRetainSecrets(t *testing.T) {
	connect2TestEnv(t)
	for _, input := range []string{"password=super-secret port=invalid", "password='super-secret", "postgresql://user:super-secret@host:invalid/db"} {
		_, err := Connect2(context.Background(), input, ConnectOptions2{})
		require.Error(t, err)
		require.NotContains(t, err.Error(), "super-secret")
		var legacy *ParseConfigError
		require.False(t, errors.As(err, &legacy))
	}
}

func TestConnect2LegacyAfterNetConnectConfigChanges(t *testing.T) {
	connect2TestEnv(t)
	ctx := connect2Context(t)
	s := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
		script := pgmock.Script{Steps: []pgmock.Step{
			pgmock.ExpectMessage(&pgproto3.StartupMessage{
				ProtocolVersion: pgproto3.ProtocolVersion30,
				Parameters:      map[string]string{"user": "new_user", "database": "new_db", "application_name": "from_hook"},
			}),
			pgmock.SendMessage(&pgproto3.AuthenticationCleartextPassword{}),
			pgmock.ExpectMessage(&pgproto3.PasswordMessage{Password: "new_password"}),
			pgmock.SendMessage(&pgproto3.AuthenticationOk{}),
			pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
			pgmock.WaitForClose(),
		}}
		return script.Run(pgproto3.NewBackend(c, c))
	}})
	config, err := ParseConfig("host=192.0.2.1 user=old_user dbname=old_db password=old_password sslmode=disable")
	require.NoError(t, err)
	config.DialFunc = s.Dial
	var validated ConnectionInfo
	config.AfterNetConnect = func(_ context.Context, cfg *Config, c net.Conn) (net.Conn, error) {
		cfg.User, cfg.Database, cfg.Password = "new_user", "new_db", "new_password"
		cfg.RuntimeParams = map[string]string{"application_name": "from_hook"}
		cfg.ValidateConnect = func(_ context.Context, conn *PgConn) error {
			validated = conn.ConnectionInfo()
			return nil
		}
		return c, nil
	}
	conn, err := ConnectConfig(ctx, config)
	require.NoError(t, err)
	defer conn.Close(ctx)
	require.Equal(t, "new_user", validated.User)
	require.Equal(t, "new_db", validated.Database)
	require.Equal(t, validated, conn.ConnectionInfo())
}

func TestConnect2LegacyAfterNetConnectFailureCleanup(t *testing.T) {
	connect2TestEnv(t)
	for _, hookErr := range []error{errors.New("wrapper failed"), nil} {
		s := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
			_, err := io.Copy(io.Discard, c)
			if errors.Is(err, io.ErrClosedPipe) {
				return nil
			}
			return err
		}})
		config, err := ParseConfig("host=192.0.2.1 user=test sslmode=disable")
		require.NoError(t, err)
		config.DialFunc = s.Dial
		var raw net.Conn
		config.AfterNetConnect = func(_ context.Context, _ *Config, c net.Conn) (net.Conn, error) { raw = c; return nil, hookErr }
		_, err = ConnectConfig(connect2Context(t), config)
		require.Error(t, err)
		if hookErr != nil {
			require.ErrorIs(t, err, hookErr)
		}
		_, err = raw.Write([]byte("closed"))
		require.Error(t, err)
	}
}
