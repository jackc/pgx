package pgconn

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommandTag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		commandTag   CommandTag
		rowsAffected int64
		isInsert     bool
		isUpdate     bool
		isDelete     bool
		isSelect     bool
	}{
		{commandTag: CommandTag{s: "INSERT 0 5"}, rowsAffected: 5, isInsert: true},
		{commandTag: CommandTag{s: "UPDATE 0"}, rowsAffected: 0, isUpdate: true},
		{commandTag: CommandTag{s: "UPDATE 1"}, rowsAffected: 1, isUpdate: true},
		{commandTag: CommandTag{s: "DELETE 0"}, rowsAffected: 0, isDelete: true},
		{commandTag: CommandTag{s: "DELETE 1"}, rowsAffected: 1, isDelete: true},
		{commandTag: CommandTag{s: "DELETE 1234567890"}, rowsAffected: 1234567890, isDelete: true},
		{commandTag: CommandTag{s: "SELECT 1"}, rowsAffected: 1, isSelect: true},
		{commandTag: CommandTag{s: "SELECT 99999999999"}, rowsAffected: 99999999999, isSelect: true},
		{commandTag: CommandTag{s: "CREATE TABLE"}, rowsAffected: 0},
		{commandTag: CommandTag{s: "ALTER TABLE"}, rowsAffected: 0},
		{commandTag: CommandTag{s: "DROP TABLE"}, rowsAffected: 0},
	}

	for i, tt := range tests {
		ct := tt.commandTag
		assert.Equalf(t, tt.rowsAffected, ct.RowsAffected(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isInsert, ct.Insert(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isUpdate, ct.Update(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isDelete, ct.Delete(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isSelect, ct.Select(), "%d. %v", i, tt.commandTag)
	}
}

// timeoutNetError is a net.Error that always reports Timeout() == true.
type timeoutNetError struct{ msg string }

func (e *timeoutNetError) Error() string   { return e.msg }
func (e *timeoutNetError) Timeout() bool   { return true }
func (e *timeoutNetError) Temporary() bool { return false }

// wrappedDialError simulates a DialError wrapping a net.Error, like the error
// produced when a dial deadline is exceeded on a custom dialer.
type wrappedDialError struct {
	addr string
	err  error
}

func (e *wrappedDialError) Error() string { return fmt.Sprintf("dial %s: %s", e.addr, e.err) }
func (e *wrappedDialError) Unwrap() error { return e.err }

func TestNormalizeTimeoutError_PreservesErrorChain(t *testing.T) {
	t.Parallel()

	inner := &timeoutNetError{msg: "i/o timeout"}
	outer := &wrappedDialError{addr: "192.0.2.1:5432", err: inner}

	// Sanity check: errors.As finds the net.Error through the wrapper.
	var netErr net.Error
	require.True(t, errors.As(outer, &netErr))

	result := normalizeTimeoutError(context.Background(), outer)

	// The result should be an errTimeout and should still unwrap to the
	// original wrappedDialError so callers can inspect dial context (address, etc.).
	var te *errTimeout
	require.True(t, errors.As(result, &te))

	var dial *wrappedDialError
	assert.True(t, errors.As(result, &dial), "original dial error should be preserved in the chain")
	assert.Equal(t, "192.0.2.1:5432", dial.addr)
}

func TestBuildConnectOneConfigsCarriesPerHostPasswords(t *testing.T) {
	t.Parallel()

	config := &Config{
		Host:     "primary.example.com",
		Port:     5432,
		Password: "primary-secret",
		LookupFunc: func(ctx context.Context, host string) ([]string, error) {
			return []string{"192.0.2.1"}, nil
		},
		Fallbacks: []*FallbackConfig{
			{Host: "replica.example.com", Port: 5432, Password: "replica-secret"},
		},
	}

	configs, errs := buildConnectOneConfigs(context.Background(), config)
	require.Empty(t, errs)
	require.Len(t, configs, 2)
	assert.Equal(t, "primary.example.com", configs[0].originalHostname)
	assert.Equal(t, "primary-secret", configs[0].password)
	assert.Equal(t, "replica.example.com", configs[1].originalHostname)
	assert.Equal(t, "replica-secret", configs[1].password)
}

// TestBuildConnectOneConfigsPasswordInheritance covers the password model of #2708: a password resolved from a
// .pgpass entry for a host is authoritative for that host, even when the entry is missing, while any other host
// inherits Config.Password as it stands at connect time.
// clearPgEnvvars empties the PG* environment variables that ParseConfig consults, so a value set
// in the environment (as on the Windows CI runners, where PGPASSWORD is set) cannot leak into a
// parse and override the password a test sets up.
func clearPgEnvvars(t *testing.T) {
	t.Helper()
	for _, envvar := range []string{"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGAPPNAME", "PGSSLMODE", "PGCONNECT_TIMEOUT", "PGSSLSNI", "PGTZ", "PGOPTIONS"} {
		t.Setenv(envvar, "")
	}
}

func TestBuildConnectOneConfigsPasswordInheritance(t *testing.T) {
	// Not parallel: clearPgEnvvars uses t.Setenv, which a parallel test cannot call. The subtests
	// are still parallel.
	clearPgEnvvars(t)

	resolveLocalhost := func(ctx context.Context, host string) ([]string, error) {
		return []string{"127.0.0.1"}, nil
	}

	t.Run("refreshed password applies to fallback hosts", func(t *testing.T) {
		t.Parallel()

		// Parsed with one password, then refreshed after parsing, as a BeforeConnect credential refresh
		// does.
		config, err := ParseConfig("host=primary.example.com,fallback.example.com user=app password=old-password sslmode=disable")
		require.NoError(t, err)
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "refreshed-password", configs[1].password)
	})

	t.Run("refreshed password applies to sslmode prefer plaintext fallback", func(t *testing.T) {
		t.Parallel()

		// A single host with sslmode=prefer has a second entry for the same host with TLS disabled.
		config, err := ParseConfig("host=primary.example.com user=app password=old-password sslmode=prefer")
		require.NoError(t, err)
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "primary.example.com", configs[0].originalHostname)
		assert.Equal(t, "primary.example.com", configs[1].originalHostname)
		assert.Nil(t, configs[1].tlsConfig)
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "refreshed-password", configs[1].password)
	})

	t.Run("fallback without a password inherits Config.Password", func(t *testing.T) {
		t.Parallel()

		// A FallbackConfig constructed without a password, as existing callers do, must not send an empty
		// password.
		config := &Config{
			Host:       "primary.example.com",
			Port:       5432,
			Password:   "shared-password",
			LookupFunc: resolveLocalhost,
			Fallbacks: []*FallbackConfig{
				{Host: "fallback.example.com", Port: 5432},
			},
		}

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "shared-password", configs[0].password)
		assert.Equal(t, "shared-password", configs[1].password)
	})

	t.Run("pgpass entry is kept when Config.Password is refreshed", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("db-primary:5432:app:app:primary-secret\ndb-replica:5432:app:app:replica-secret\n"), 0o600)
		require.NoError(t, err)

		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=db-primary,db-replica dbname=app user=app sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		// The primary follows Config.Password, as before this change; each fallback keeps the password its
		// own .pgpass entry resolved to.
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "replica-secret", configs[1].password)
	})

	t.Run("missing pgpass entry stays empty", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("db-primary:5432:app:app:primary-secret\n"), 0o600)
		require.NoError(t, err)

		// db-replica has no entry, so it must send no password even though Config.Password holds the
		// primary host's entry.
		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=db-primary,db-replica dbname=app user=app sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "primary-secret", configs[0].password)
		assert.Equal(t, "", configs[1].password)
	})

	t.Run("unmatched hosts inherit refreshed password when pgpass has only unrelated entries", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("other.example.com:5432:app:app:someone-elses-password\n"), 0o600)
		require.NoError(t, err)

		// The .pgpass file is readable but has no entry for either host. A missing match is not a
		// host-specific credential: neither host is marked as passfile-derived, so a password
		// refreshed after parsing (e.g. in BeforeConnect) still reaches both of them — the same
		// as when the file is absent.
		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=primary.example.com,fallback.example.com dbname=app user=app sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		require.False(t, config.passwordFromPassfile)
		require.False(t, config.Fallbacks[0].passwordFromPassfile)
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "refreshed-password", configs[1].password)
	})

	t.Run("pgpass entry on prefer plaintext fallback follows refresh", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("primary.example.com:5432:app:app:pgpass-password\n"), 0o600)
		require.NoError(t, err)

		// A single host with sslmode=prefer has a second entry for the same host with TLS disabled. It
		// is the primary host itself, so a password refreshed after parsing must apply to it, not the
		// .pgpass entry resolved at parse time.
		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=primary.example.com dbname=app user=app sslmode=prefer passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "primary.example.com", configs[0].originalHostname)
		assert.Equal(t, "primary.example.com", configs[1].originalHostname)
		assert.Nil(t, configs[1].tlsConfig)
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "refreshed-password", configs[1].password)
	})

	t.Run("missing pgpass entry on prefer plaintext fallback follows refresh", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("other.example.com:5432:app:app:someone-elses-password\n"), 0o600)
		require.NoError(t, err)

		// The .pgpass file is readable but has no entry for this host. The plaintext retry must not send
		// the empty password it was resolved to once Config.Password is refreshed.
		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=primary.example.com dbname=app user=app sslmode=prefer passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "refreshed-password", configs[1].password)
	})

	t.Run("demoted primary inherits refreshed shared password", func(t *testing.T) {
		t.Parallel()

		// Rotate the primary into the fallback list as RandomizeHostOrderFunc does, promoting the
		// fallback host, then refresh the shared password. The demoted host must not be pinned to the
		// password as it stood when the hosts were reordered.
		config, err := ParseConfig("host=primary.example.com,fallback.example.com user=app password=old-password sslmode=disable")
		require.NoError(t, err)
		demoted := config.PrimaryFallback()
		config.Host = "fallback.example.com"
		config.Port = 5432
		config.Fallbacks = []*FallbackConfig{demoted}
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "fallback.example.com", configs[0].originalHostname)
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "primary.example.com", configs[1].originalHostname)
		assert.Equal(t, "refreshed-password", configs[1].password)
	})

	t.Run("demoted primary keeps its own pgpass entry", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("db-primary:5432:app:app:primary-secret\ndb-replica:5432:app:app:replica-secret\n"), 0o600)
		require.NoError(t, err)

		// Rotate the primary into the fallback list as RandomizeHostOrderFunc does, promoting the
		// replica (which becomes the config password, as RandomizeHostOrderFunc sets it). The demoted
		// host keeps the password its own .pgpass entry resolved to.
		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=db-primary,db-replica dbname=app user=app sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		demoted := config.PrimaryFallback()
		config.Host = "db-replica"
		config.Port = 5432
		config.Password = "replica-secret"
		config.Fallbacks = []*FallbackConfig{demoted}
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "db-replica", configs[0].originalHostname)
		assert.Equal(t, "replica-secret", configs[0].password)
		assert.Equal(t, "db-primary", configs[1].originalHostname)
		assert.Equal(t, "primary-secret", configs[1].password)
	})

	t.Run("unmatched fallback inherits refreshed password when pgpass matches only the primary", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("db-primary:5432:app:app:primary-secret\n"), 0o600)
		require.NoError(t, err)

		// The .pgpass file matches only the primary host, so Config.Password holds the primary's
		// entry at parse time. A password refreshed after parsing (e.g. in BeforeConnect) replaces
		// it: the primary uses the replacement, and a fallback with no entry of its own must inherit
		// the replacement too — the flag still describes the value originally parsed, not the value
		// Config.Password holds now.
		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=db-primary,db-replica dbname=app user=app sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		config.Password = "refreshed-password"
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "refreshed-password", configs[0].password)
		assert.Equal(t, "refreshed-password", configs[1].password)
	})

	t.Run("passwordless fallback appended after shuffle does not inherit promoted pgpass entry", func(t *testing.T) {
		t.Parallel()

		tfName := filepath.Join(t.TempDir(), "pgpass")
		err := os.WriteFile(tfName, []byte("db-replica:5432:app:app:replica-secret\n"), 0o600)
		require.NoError(t, err)

		// The state RandomizeHostOrderFunc leaves behind when it promotes the only host with a
		// .pgpass entry: Config.Password holds that host's entry and is marked as passfile-derived.
		// A fallback appended after the shuffle, with no password of its own, must not inherit the
		// promoted host's credential.
		// Escape backslashes in the path for the keyword/value parser: on Windows the
		// temp path contains them and each would otherwise escape the next character.
		config, err := ParseConfig(fmt.Sprintf("host=db-replica dbname=app user=app sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
		require.NoError(t, err)
		require.Equal(t, "replica-secret", config.Password)
		require.True(t, config.passwordFromPassfile)
		config.Fallbacks = append(config.Fallbacks, &FallbackConfig{Host: "db-other", Port: 5432})
		config.LookupFunc = resolveLocalhost

		configs, errs := buildConnectOneConfigs(context.Background(), config)
		require.Empty(t, errs)
		require.Len(t, configs, 2)
		assert.Equal(t, "replica-secret", configs[0].password)
		assert.Equal(t, "", configs[1].password)
	})
}

// TestParseConfigDocCommentStaysAttached pins the #2708 sixth-round review: the helper
// findPassfilePassword must not sit between ParseConfig's doc comment and ParseConfig, or
// go doc prints only the signature and the connection-string reference is lost.
func TestParseConfigDocCommentStaysAttached(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "config.go", nil, parser.ParseComments)
	require.NoError(t, err)
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "ParseConfig" {
			continue
		}
		require.NotNil(t, fn.Doc, "ParseConfig must keep its doc comment attached")
		assert.Contains(t, fn.Doc.Text(), "connection string")
		return
	}
	t.Fatal("ParseConfig not found in config.go")
}
