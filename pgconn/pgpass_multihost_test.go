package pgconn_test

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseConfigPgpassPerHostFallback(t *testing.T) {
	clearPgEnvvars(t)

	passfilePath := filepath.ToSlash(filepath.Join(t.TempDir(), "pgpass"))
	passfileBody := "" +
		"db-primary:5432:app:app:primary-secret\n" +
		"db-replica:5432:app:app:replica-secret\n" +
		"only-replica:5432:app:app:only-secret\n"
	require.NoError(t, os.WriteFile(passfilePath, []byte(passfileBody), 0o600))

	dialedPassword := func(t *testing.T, connString string, rejectAddress string) string {
		t.Helper()
		cfg, err := pgconn.ParseConfig(connString)
		require.NoError(t, err)
		cfg = cfg.Copy()
		cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
			return []string{host}, nil
		}

		var gotPassword string
		done := make(chan error, 1)
		cfg.DialFunc = func(_ context.Context, _ string, address string) (net.Conn, error) {
			if address == rejectAddress {
				return nil, errors.New("dial refused")
			}
			server, client := net.Pipe()
			go func() {
				defer server.Close()
				b := pgproto3.NewBackend(server, server)
				if _, err := b.ReceiveStartupMessage(); err != nil {
					done <- err
					return
				}
				b.Send(&pgproto3.AuthenticationCleartextPassword{})
				if err := b.Flush(); err != nil {
					done <- err
					return
				}
				msg, err := b.Receive()
				if err != nil {
					done <- err
					return
				}
				pwMsg, ok := msg.(*pgproto3.PasswordMessage)
				if !ok {
					done <- fmt.Errorf("expected PasswordMessage, got %T", msg)
					return
				}
				gotPassword = pwMsg.Password
				b.Send(&pgproto3.AuthenticationOk{})
				b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := b.Flush(); err != nil {
					done <- err
					return
				}
				_, _ = b.Receive()
				done <- nil
			}()
			return client, nil
		}

		conn, err := pgconn.ConnectConfig(context.Background(), cfg)
		require.NoError(t, err)
		require.NoError(t, conn.Close(context.Background()))
		require.NoError(t, <-done)
		return gotPassword
	}

	t.Run("distinct passfile passwords per fallback host", func(t *testing.T) {
		connStr := fmt.Sprintf("host=db-primary,db-replica dbname=app user=app sslmode=disable passfile=%s", passfilePath)
		assert.Equal(t, "primary-secret", dialedPassword(t, connStr, ""))
		assert.Equal(t, "replica-secret", dialedPassword(t, connStr, "db-primary:5432"))
	})

	t.Run("first host missing from passfile, fallback host present", func(t *testing.T) {
		connStr := fmt.Sprintf("host=no-entry,only-replica dbname=app user=app sslmode=disable passfile=%s", passfilePath)
		assert.Equal(t, "only-secret", dialedPassword(t, connStr, "no-entry:5432"))
	})

	t.Run("first host present in passfile, fallback host missing does not inherit primary password", func(t *testing.T) {
		connStr := fmt.Sprintf("host=db-primary,no-entry dbname=app user=app sslmode=disable passfile=%s", passfilePath)
		assert.Equal(t, "", dialedPassword(t, connStr, "db-primary:5432"))
	})

	t.Run("manual FallbackConfig without passfile inherits Config.Password", func(t *testing.T) {
		cfg, err := pgconn.ParseConfig("host=bad-host dbname=app user=app password=manual-secret sslmode=disable")
		require.NoError(t, err)
		cfg.Fallbacks = []*pgconn.FallbackConfig{{Host: "good-host", Port: 5432}}
		cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
			return []string{host}, nil
		}
		var gotPassword string
		done := make(chan error, 1)
		cfg.DialFunc = func(_ context.Context, _ string, address string) (net.Conn, error) {
			if address == "bad-host:5432" {
				return nil, errors.New("dial refused")
			}
			server, client := net.Pipe()
			go func() {
				defer server.Close()
				b := pgproto3.NewBackend(server, server)
				if _, err := b.ReceiveStartupMessage(); err != nil {
					done <- err
					return
				}
				b.Send(&pgproto3.AuthenticationCleartextPassword{})
				_ = b.Flush()
				msg, err := b.Receive()
				if err != nil {
					done <- err
					return
				}
				pwMsg, ok := msg.(*pgproto3.PasswordMessage)
				if !ok {
					done <- fmt.Errorf("expected PasswordMessage, got %T", msg)
					return
				}
				gotPassword = pwMsg.Password
				b.Send(&pgproto3.AuthenticationOk{})
				b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				_ = b.Flush()
				_, _ = b.Receive()
				done <- nil
			}()
			return client, nil
		}
		conn, err := pgconn.ConnectConfig(context.Background(), cfg)
		require.NoError(t, err)
		require.NoError(t, conn.Close(context.Background()))
		require.NoError(t, <-done)
		assert.Equal(t, "manual-secret", gotPassword)
	})

	t.Run("fallback host uses passfile password for MD5 auth", func(t *testing.T) {
		connStr := fmt.Sprintf("host=no-entry,only-replica dbname=app user=app sslmode=disable passfile=%s", passfilePath)
		cfg, err := pgconn.ParseConfig(connStr)
		require.NoError(t, err)
		cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
			return []string{host}, nil
		}
		salt := [4]byte{1, 2, 3, 4}
		inner := md5.Sum([]byte("only-secretapp"))
		outer := md5.Sum(append([]byte(hex.EncodeToString(inner[:])), salt[:]...))
		wantDigest := "md5" + hex.EncodeToString(outer[:])

		var gotDigest string
		done := make(chan error, 1)
		cfg.DialFunc = func(_ context.Context, _ string, address string) (net.Conn, error) {
			if address == "no-entry:5432" {
				return nil, errors.New("dial refused")
			}
			server, client := net.Pipe()
			go func() {
				defer server.Close()
				b := pgproto3.NewBackend(server, server)
				if _, err := b.ReceiveStartupMessage(); err != nil {
					done <- err
					return
				}
				b.Send(&pgproto3.AuthenticationMD5Password{Salt: salt})
				if err := b.Flush(); err != nil {
					done <- err
					return
				}
				msg, err := b.Receive()
				if err != nil {
					done <- err
					return
				}
				pwMsg, ok := msg.(*pgproto3.PasswordMessage)
				if !ok {
					done <- fmt.Errorf("expected PasswordMessage, got %T", msg)
					return
				}
				gotDigest = pwMsg.Password
				b.Send(&pgproto3.AuthenticationOk{})
				b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := b.Flush(); err != nil {
					done <- err
					return
				}
				_, _ = b.Receive()
				done <- nil
			}()
			return client, nil
		}
		conn, err := pgconn.ConnectConfig(context.Background(), cfg)
		require.NoError(t, err)
		require.NoError(t, conn.Close(context.Background()))
		require.NoError(t, <-done)
		assert.Equal(t, wantDigest, gotDigest)
	})

	t.Run("post-ParseConfig password override preserved on fallback retries with readable passfile", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			connStr  string
			failAddr string
		}{
			{
				name:     "unmatched single host with sslmode=prefer",
				connStr:  fmt.Sprintf("host=no-entry dbname=app user=app sslmode=prefer passfile=%s", passfilePath),
				failAddr: "no-entry:5432",
			},
			{
				name:     "matched multi-host with passfile",
				connStr:  fmt.Sprintf("host=db-primary,db-replica dbname=app user=app sslmode=disable passfile=%s", passfilePath),
				failAddr: "db-primary:5432",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg, err := pgconn.ParseConfig(tc.connStr)
				require.NoError(t, err)
				cfg = cfg.Copy()
				cfg.Password = "before-connect-token"
				cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
					return []string{host}, nil
				}

				attempts := 0
				var gotPassword string
				done := make(chan error, 1)
				cfg.DialFunc = func(_ context.Context, _ string, address string) (net.Conn, error) {
					attempts++
					if attempts == 1 && address == tc.failAddr {
						return nil, errors.New("first dial refused")
					}
					server, client := net.Pipe()
					go func() {
						defer server.Close()
						b := pgproto3.NewBackend(server, server)
						if _, err := b.ReceiveStartupMessage(); err != nil {
							done <- err
							return
						}
						b.Send(&pgproto3.AuthenticationCleartextPassword{})
						if err := b.Flush(); err != nil {
							done <- err
							return
						}
						msg, err := b.Receive()
						if err != nil {
							done <- err
							return
						}
						pwMsg, ok := msg.(*pgproto3.PasswordMessage)
						if !ok {
							done <- fmt.Errorf("expected PasswordMessage, got %T", msg)
							return
						}
						gotPassword = pwMsg.Password
						b.Send(&pgproto3.AuthenticationOk{})
						b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
						if err := b.Flush(); err != nil {
							done <- err
							return
						}
						_, _ = b.Receive()
						done <- nil
					}()
					return client, nil
				}

				conn, err := pgconn.ConnectConfig(context.Background(), cfg)
				require.NoError(t, err)
				require.NoError(t, conn.Close(context.Background()))
				require.NoError(t, <-done)
				assert.Equal(t, 2, attempts)
				assert.Equal(t, "before-connect-token", gotPassword)
			})
		}
	})
}
