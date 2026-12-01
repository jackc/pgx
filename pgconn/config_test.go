package pgconn_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipOnWindows(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FIXME: skipping on Windows, investigate why this test fails in CI environment")
	}
}

func getDefaultPort(t *testing.T) uint16 {
	if envPGPORT := os.Getenv("PGPORT"); envPGPORT != "" {
		p, err := strconv.ParseUint(envPGPORT, 10, 16)
		require.NoError(t, err)
		return uint16(p)
	}
	return 5432
}

func getDefaultUser(t *testing.T) string {
	if pguser := os.Getenv("PGUSER"); pguser != "" {
		return pguser
	}

	var osUserName string
	osUser, err := user.Current()
	if err == nil {
		// Windows gives us the username here as `DOMAIN\user` or `LOCALPCNAME\user`,
		// but the libpq default is just the `user` portion, so we strip off the first part.
		if runtime.GOOS == "windows" && strings.Contains(osUser.Username, "\\") {
			osUserName = osUser.Username[strings.LastIndex(osUser.Username, "\\")+1:]
		} else {
			osUserName = osUser.Username
		}
	}

	return osUserName
}

var pgEnvvars = []string{"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGAPPNAME", "PGSSLMODE", "PGCONNECT_TIMEOUT", "PGSSLSNI", "PGTZ", "PGOPTIONS"}

func clearPgEnvvars(t *testing.T) {
	for _, env := range pgEnvvars {
		t.Setenv(env, "")
	}
}

func TestParseConfig(t *testing.T) {
	skipOnWindows(t)
	clearPgEnvvars(t)

	config, err := pgconn.ParseConfig("")
	require.NoError(t, err)
	defaultHost := config.Host

	defaultUser := getDefaultUser(t)
	defaultPort := getDefaultPort(t)

	tests := []struct {
		name       string
		connString string
		config     *pgconn.Config
	}{
		// Test all sslmodes
		{
			name:       "sslmode not set (prefer)",
			connString: "postgres://jack:secret@localhost:5432/mydb",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "localhost",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "localhost",
				},
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "localhost",
						Port:      5432,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "sslmode disable",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "sslmode allow",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=allow",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host: "localhost",
						Port: 5432,
						TLSConfig: &tls.Config{
							InsecureSkipVerify: true,
							ServerName:         "localhost",
						},
					},
				},
			},
		},
		{
			name:       "sslmode prefer",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=prefer",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "localhost",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "localhost",
				},
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "localhost",
						Port:      5432,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "sslmode require",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=require",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "localhost",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "localhost",
				},
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "sslmode verify-ca",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=verify-ca",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "localhost",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "localhost",
				},
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "sslmode verify-full",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=verify-full",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     &tls.Config{ServerName: "localhost"},
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url everything",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable&application_name=pgxtest&search_path=myschema&connect_timeout=5",
			config: &pgconn.Config{
				User:           "jack",
				Password:       "secret",
				Host:           "localhost",
				Port:           5432,
				Database:       "mydb",
				TLSConfig:      nil,
				ConnectTimeout: 5 * time.Second,
				RuntimeParams: map[string]string{
					"application_name": "pgxtest",
					"search_path":      "myschema",
				},
			},
		},
		{
			name:       "database url missing password",
			connString: "postgres://jack@localhost:5432/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url missing user and password",
			connString: "postgres://localhost:5432/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          defaultUser,
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url explicit port",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url missing port",
			connString: "postgres://jack:secret@localhost/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "localhost",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url unix domain socket host",
			connString: "postgres:///foo?host=/tmp",
			config: &pgconn.Config{
				User:          defaultUser,
				Host:          "/tmp",
				Port:          defaultPort,
				Database:      "foo",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url unix domain socket host on windows",
			connString: "postgres:///foo?host=C:\\tmp",
			config: &pgconn.Config{
				User:          defaultUser,
				Host:          "C:\\tmp",
				Port:          defaultPort,
				Database:      "foo",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url dbname",
			connString: "postgres://localhost/?dbname=foo&sslmode=disable",
			config: &pgconn.Config{
				User:          defaultUser,
				Host:          "localhost",
				Port:          defaultPort,
				Database:      "foo",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url postgresql protocol",
			connString: "postgresql://jack@localhost:5432/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url IPv4 with port",
			connString: "postgresql://jack@127.0.0.1:5433/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "127.0.0.1",
				Port:          5433,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url IPv6 with port",
			connString: "postgresql://jack@[2001:db8::1]:5433/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "2001:db8::1",
				Port:          5433,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "database url IPv6 no port",
			connString: "postgresql://jack@[2001:db8::1]/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "2001:db8::1",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "Key/value everything",
			connString: "user=jack password=secret host=localhost port=5432 dbname=mydb sslmode=disable application_name=pgxtest search_path=myschema connect_timeout=5",
			config: &pgconn.Config{
				User:           "jack",
				Password:       "secret",
				Host:           "localhost",
				Port:           5432,
				Database:       "mydb",
				TLSConfig:      nil,
				ConnectTimeout: 5 * time.Second,
				RuntimeParams: map[string]string{
					"application_name": "pgxtest",
					"search_path":      "myschema",
				},
			},
		},
		{
			name:       "Key/value with escaped single quote",
			connString: "user=jack\\'s password=secret host=localhost port=5432 dbname=mydb sslmode=disable",
			config: &pgconn.Config{
				User:          "jack's",
				Password:      "secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "Key/value with escaped backslash",
			connString: "user=jack password=sooper\\\\secret host=localhost port=5432 dbname=mydb sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "sooper\\secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "Key/value with single quoted values",
			connString: "user='jack' host='localhost' dbname='mydb' sslmode='disable'",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "localhost",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "Key/value with single quoted value with escaped single quote",
			connString: "user='jack\\'s' host='localhost' dbname='mydb' sslmode='disable'",
			config: &pgconn.Config{
				User:          "jack's",
				Host:          "localhost",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "Key/value with empty single quoted value",
			connString: "user='jack' password='' host='localhost' dbname='mydb' sslmode='disable'",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "localhost",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "Key/value with space between key and value",
			connString: "user = 'jack' password = '' host = 'localhost' dbname = 'mydb' sslmode='disable'",
			config: &pgconn.Config{
				User:          "jack",
				Host:          "localhost",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "URL multiple hosts",
			connString: "postgres://jack:secret@foo,bar,baz/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "foo",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "bar",
						Port:      defaultPort,
						TLSConfig: nil,
					},
					{
						Host:      "baz",
						Port:      defaultPort,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "URL multiple hosts and ports",
			connString: "postgres://jack:secret@foo:1,bar:2,baz:3/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "foo",
				Port:          1,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "bar",
						Port:      2,
						TLSConfig: nil,
					},
					{
						Host:      "baz",
						Port:      3,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "URL multiple hosts with some ports omitted",
			connString: "postgres://jack:secret@foo,bar:5433/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "foo",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "bar",
						Port:      5433,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "URL multiple hosts with empty middle host",
			connString: "postgres://jack:secret@foo,,baz/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "foo",
				Port:          defaultPort,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      defaultHost,
						Port:      defaultPort,
						TLSConfig: nil,
					},
					{
						Host:      "baz",
						Port:      defaultPort,
						TLSConfig: nil,
					},
				},
			},
		},
		// https://github.com/jackc/pgconn/issues/72
		{
			name:       "URL without host but with port still uses default host",
			connString: "postgres://jack:secret@:1/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          defaultHost,
				Port:          1,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "Key/value multiple hosts one port",
			connString: "user=jack password=secret host=foo,bar,baz port=5432 dbname=mydb sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "foo",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "bar",
						Port:      5432,
						TLSConfig: nil,
					},
					{
						Host:      "baz",
						Port:      5432,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "Key/value multiple hosts multiple ports",
			connString: "user=jack password=secret host=foo,bar,baz port=1,2,3 dbname=mydb sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "foo",
				Port:          1,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "bar",
						Port:      2,
						TLSConfig: nil,
					},
					{
						Host:      "baz",
						Port:      3,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "multiple hosts and fallback tls",
			connString: "user=jack password=secret host=foo,bar,baz dbname=mydb sslmode=prefer",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "foo",
				Port:     defaultPort,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "foo",
				},
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "foo",
						Port:      defaultPort,
						TLSConfig: nil,
					},
					{
						Host: "bar",
						Port: defaultPort,
						TLSConfig: &tls.Config{
							InsecureSkipVerify: true,
							ServerName:         "bar",
						},
					},
					{
						Host:      "bar",
						Port:      defaultPort,
						TLSConfig: nil,
					},
					{
						Host: "baz",
						Port: defaultPort,
						TLSConfig: &tls.Config{
							InsecureSkipVerify: true,
							ServerName:         "baz",
						},
					},
					{
						Host:      "baz",
						Port:      defaultPort,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "target_session_attrs read-write",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable&target_session_attrs=read-write",
			config: &pgconn.Config{
				User:            "jack",
				Password:        "secret",
				Host:            "localhost",
				Port:            5432,
				Database:        "mydb",
				TLSConfig:       nil,
				RuntimeParams:   map[string]string{},
				ValidateConnect: pgconn.ValidateConnectTargetSessionAttrsReadWrite,
			},
		},
		{
			name:       "target_session_attrs read-only",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable&target_session_attrs=read-only",
			config: &pgconn.Config{
				User:            "jack",
				Password:        "secret",
				Host:            "localhost",
				Port:            5432,
				Database:        "mydb",
				TLSConfig:       nil,
				RuntimeParams:   map[string]string{},
				ValidateConnect: pgconn.ValidateConnectTargetSessionAttrsReadOnly,
			},
		},
		{
			name:       "target_session_attrs primary",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable&target_session_attrs=primary",
			config: &pgconn.Config{
				User:            "jack",
				Password:        "secret",
				Host:            "localhost",
				Port:            5432,
				Database:        "mydb",
				TLSConfig:       nil,
				RuntimeParams:   map[string]string{},
				ValidateConnect: pgconn.ValidateConnectTargetSessionAttrsPrimary,
			},
		},
		{
			name:       "target_session_attrs standby",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable&target_session_attrs=standby",
			config: &pgconn.Config{
				User:            "jack",
				Password:        "secret",
				Host:            "localhost",
				Port:            5432,
				Database:        "mydb",
				TLSConfig:       nil,
				RuntimeParams:   map[string]string{},
				ValidateConnect: pgconn.ValidateConnectTargetSessionAttrsStandby,
			},
		},
		{
			name:       "target_session_attrs prefer-standby",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable&target_session_attrs=prefer-standby",
			config: &pgconn.Config{
				User:            "jack",
				Password:        "secret",
				Host:            "localhost",
				Port:            5432,
				Database:        "mydb",
				TLSConfig:       nil,
				RuntimeParams:   map[string]string{},
				ValidateConnect: pgconn.ValidateConnectTargetSessionAttrsPreferStandby,
			},
		},
		{
			name:       "target_session_attrs any",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable&target_session_attrs=any",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "target_session_attrs not set (any)",
			connString: "postgres://jack:secret@localhost:5432/mydb?sslmode=disable",
			config: &pgconn.Config{
				User:          "jack",
				Password:      "secret",
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "SNI is set by default",
			connString: "postgres://jack:secret@sni.test:5432/mydb?sslmode=require",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "sni.test",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "sni.test",
				},
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "SNI is not set for IPv4",
			connString: "postgres://jack:secret@1.1.1.1:5432/mydb?sslmode=require",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "1.1.1.1",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
				},
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "SNI is not set for IPv6",
			connString: "postgres://jack:secret@[::1]:5432/mydb?sslmode=require",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "::1",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
				},
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "SNI is not set when disabled (URL-style)",
			connString: "postgres://jack:secret@sni.test:5432/mydb?sslmode=require&sslsni=0",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "sni.test",
				Port:     5432,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
				},
				RuntimeParams: map[string]string{},
			},
		},
		{
			name:       "SNI is not set when disabled (key/value style)",
			connString: "user=jack password=secret host=sni.test dbname=mydb sslmode=require sslsni=0",
			config: &pgconn.Config{
				User:     "jack",
				Password: "secret",
				Host:     "sni.test",
				Port:     defaultPort,
				Database: "mydb",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
				},
				RuntimeParams: map[string]string{},
			},
		},
	}

	for i, tt := range tests {
		config, err := pgconn.ParseConfig(tt.connString)
		if !assert.Nilf(t, err, "Test %d (%s)", i, tt.name) {
			continue
		}

		assertConfigsEqual(t, tt.config, config, fmt.Sprintf("Test %d (%s)", i, tt.name))
	}
}

func TestParseConfigHostPortCountMismatch(t *testing.T) {
	t.Parallel()

	// Like libpq, a single port applies to every host, but any other port
	// count must match the host count exactly.
	tests := []string{
		"host=h1,h2,h3 port=1,2",
		"host=h1 port=1,2",
		"postgres://h1,h2,h3/mydb?port=1,2",
	}
	for _, connString := range tests {
		_, err := pgconn.ParseConfig(connString)
		require.Error(t, err, connString)
		assert.Contains(t, err.Error(), "could not match 2 port numbers to", connString)
	}
}

func TestParseConfigErrorsRedactQueryCredentials(t *testing.T) {
	t.Parallel()

	// Passwords can be supplied as URI query parameters. The best-effort
	// redactor should recognize these particular URI shapes just as it does
	// userinfo passwords. It has to see keys the way the parser does:
	// percent-decoded (so encoded spellings like pass%77ord are still password
	// keys) and with the whole raw value masked (so a value with a space does
	// not leak its tail). Arbitrary invalid connection strings are not covered
	// by a guarantee because their component boundaries can be ambiguous.
	tests := []struct {
		connString   string
		wantRedacted string
	}{
		{"postgres://host/db?password=supersecret&zzz", "password=xxxxx"},
		{"postgres://host/db?sslpassword=supersecret&zzz", "sslpassword=xxxxx"},
		{"postgres://host/db?password=supersecret&sslmode=invalid", "password=xxxxx"},
		{"postgres://host/db?pass%77ord=supersecret&sslmode=invalid", "pass%77ord=xxxxx"},
		{"postgres://host/db?%70assword=supersecret&zzz", "%70assword=xxxxx"},
		{"postgres://host/db?sslpass%77ord=supersecret&zzz", "sslpass%77ord=xxxxx"},
		{"postgres://host/db?password=super secretpart", "password=xxxxx"},
		// A literal '?' inside an IPv6 bracket is host data (bracket contents
		// are unvalidated); it must not be mistaken for the query start.
		{"postgres://[foo?bar]/db?password=supersecret&sslmode=invalid", "password=xxxxx"},
		// A valid URI with an ordinary '@' in a query value before the
		// password parameter: the stranded-credential heuristic must not run
		// on a string that parses cleanly, or its greedy ':...@' mask would
		// swallow the '/' and '?' delimiters and leave the query -- password
		// included -- unredacted.
		{"postgres://host:5432/db?application_name=me@example.com&password=supersecret&sslmode=invalid", "password=xxxxx"},
		{"postgres://host/db?options=-cfoo@bar&password=supersecret&sslmode=invalid", "password=xxxxx"},
		{"postgres://user:supersecret@host:5432/db?tag=x@y&password=secretpart&sslmode=invalid", "password=xxxxx"},
		// For this malformed shape, the best-effort heuristic should mask a
		// stranded password containing ':' whole rather than split at its colons.
		{"postgres://a@user:supersecret:secretpart@host/db", ":xxxxxx@"},
	}
	for _, tt := range tests {
		_, err := pgconn.ParseConfig(tt.connString)
		require.Error(t, err, tt.connString)
		assert.NotContains(t, err.Error(), "supersecret", tt.connString)
		assert.NotContains(t, err.Error(), "secretpart", tt.connString)
		assert.Contains(t, err.Error(), tt.wantRedacted, tt.connString)
	}
}

func TestParseConfigMultiHostURLShadowsPGPORT(t *testing.T) {
	// Like libpq, a multi-host URI without explicit ports produces an
	// (all-empty) port list that takes precedence over PGPORT, so every host
	// uses the default port rather than PGPORT causing a count mismatch.
	t.Setenv("PGPORT", "1,2")

	config, err := pgconn.ParseConfig("postgres://foo,bar,baz/mydb?sslmode=disable")
	require.NoError(t, err)
	assert.EqualValues(t, 5432, config.Port)
	require.Len(t, config.Fallbacks, 2)
	assert.EqualValues(t, 5432, config.Fallbacks[0].Port)
	assert.EqualValues(t, 5432, config.Fallbacks[1].Port)
}

func TestParseConfigAllowedKeysMultiHostImplicitPort(t *testing.T) {
	t.Parallel()

	// The implicit all-empty port list generated for a multi-host URI carries
	// no user-supplied value and must not trip ConnStringAllowedKeys.
	opts := pgconn.ParseConfigOptions{ConnStringAllowedKeys: []string{"host", "dbname", "sslmode"}}
	_, err := pgconn.ParseConfigWithOptions("postgres://foo,bar/mydb?sslmode=disable", opts)
	require.NoError(t, err)

	// An explicit port is still checked -- including an explicitly supplied
	// empty port (?port= or keyword/value port=), which is user-supplied port
	// text and, present but empty, still shadows PGPORT.
	for _, connString := range []string{
		"postgres://foo,bar:5433/mydb?sslmode=disable",
		"postgres://foo,bar/mydb?port=&sslmode=disable",
		"postgres://foo: /mydb?sslmode=disable", // port of spaces decodes to empty but is supplied port text
		"host=foo sslmode=disable port=",
		"host=foo,bar sslmode=disable port=,,",
	} {
		_, err = pgconn.ParseConfigWithOptions(connString, opts)
		require.Error(t, err, connString)
		require.ErrorContains(t, err, `connection string key "port" is not in ConnStringAllowedKeys`, connString)
	}
}

func TestParseConfigAllowedKeysSSLAlias(t *testing.T) {
	t.Parallel()

	// ?ssl=true is the URI-only JDBC alias for sslmode=require. The allow-list
	// accepts it under either spelling: "ssl" (the key the user wrote) or
	// "sslmode" (the key it means), like the dbname/database pair.
	sslOpts := pgconn.ParseConfigOptions{ConnStringAllowedKeys: []string{"host", "dbname", "ssl"}}
	sslmodeOpts := pgconn.ParseConfigOptions{ConnStringAllowedKeys: []string{"host", "dbname", "sslmode"}}
	neitherOpts := pgconn.ParseConfigOptions{ConnStringAllowedKeys: []string{"host", "dbname"}}

	_, err := pgconn.ParseConfigWithOptions("postgres://h/db?ssl=true", sslOpts)
	require.NoError(t, err)
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?ssl=true", sslmodeOpts)
	require.NoError(t, err)
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?ssl=true", neitherOpts)
	require.ErrorContains(t, err, "is not in ConnStringAllowedKeys")

	// A non-"true" ssl value is not the alias; it stays under its own key.
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?ssl=false", sslOpts)
	require.NoError(t, err)
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?ssl=false", sslmodeOpts)
	require.ErrorContains(t, err, `connection string key "ssl" is not in ConnStringAllowedKeys`)

	// Allowing "ssl" does not allow an explicit sslmode key, even when an
	// earlier ssl=true rewrite was later superseded by it.
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?sslmode=require", sslOpts)
	require.ErrorContains(t, err, `connection string key "sslmode" is not in ConnStringAllowedKeys`)
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?ssl=true&sslmode=require", sslOpts)
	require.ErrorContains(t, err, `connection string key "sslmode" is not in ConnStringAllowedKeys`)

	// Superseded occurrences still count: every spelling the user wrote must
	// be allowed, even when a later parameter overwrote or deleted it under
	// last-occurrence-wins.
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?sslmode=disable&ssl=true", sslOpts)
	require.ErrorContains(t, err, `connection string key "sslmode" is not in ConnStringAllowedKeys`)
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?ssl=false&ssl=true", sslmodeOpts)
	require.ErrorContains(t, err, `connection string key "ssl" is not in ConnStringAllowedKeys`)
	_, err = pgconn.ParseConfigWithOptions("postgres://h/db?sslmode=disable&ssl=true", sslmodeOpts)
	require.NoError(t, err)
}

func TestParseConfigURLErrors(t *testing.T) {
	t.Parallel()

	// URL parse failures mirror libpq's error cases. See
	// parse_url_test.go for the full corpus; these just confirm the errors
	// surface through ParseConfig wrapped as ParseConfigError.
	tests := []struct {
		connString string
		errText    string
	}{
		{"postgres://[::1", `end of string reached when looking for matching "]" in IPv6 host address in URI`},
		{"postgres://host?sslmode=%zz", `invalid percent-encoded token: "%zz"`},
		{"postgres://host?zzz", `missing key/value separator "=" in URI query parameter: "zzz"`},
		{"postgres://host?key=key=value", `extra key/value separator "=" in URI query parameter: "key"`},
	}
	for _, tt := range tests {
		_, err := pgconn.ParseConfig(tt.connString)
		require.Error(t, err, tt.connString)
		assert.Contains(t, err.Error(), "failed to parse as URL", tt.connString)
		assert.Contains(t, err.Error(), tt.errText, tt.connString)
	}
}

// https://github.com/jackc/pgconn/issues/47
func TestParseConfigKVWithTrailingEmptyEqualDoesNotPanic(t *testing.T) {
	_, err := pgconn.ParseConfig("host= user= password= port= database=")
	require.NoError(t, err)
}

func TestParseConfigKVLeadingEqual(t *testing.T) {
	_, err := pgconn.ParseConfig("= user=jack")
	require.Error(t, err)
}

// https://github.com/jackc/pgconn/issues/49
// A trailing backslash in an unquoted value escapes the end of the string.
// libpq drops it and accepts the string, so pgx does too; it was rejected with
// "invalid backslash" from be69c1c1 until the parser was aligned with libpq.
// The original report was that this input must not panic.
func TestParseConfigKVTrailingBackslash(t *testing.T) {
	config, err := pgconn.ParseConfig(`host=x\`)
	require.NoError(t, err)
	assert.Equal(t, "x", config.Host)

	_, err = pgconn.ParseConfig(`x=x\`)
	require.NoError(t, err)
}

// A backslash as the last byte of an unterminated quoted value must be
// rejected as an unterminated string, not panic with a slice bounds error.
// The quoted-string loop advances past a backslash without bounds-checking
// the resulting index, so `='\` (and `0='\`, reached via the pgxpool path)
// previously panicked with "slice bounds out of range [:2] with length 1".
func TestParseConfigKVQuotedTrailingBackslashDoesNotPanic(t *testing.T) {
	tests := []struct {
		name       string
		connString string
	}{
		{name: "bare quoted trailing backslash", connString: `='\`},
		{name: "quoted trailing backslash with key", connString: `0='\`},
		{name: "quoted trailing backslash after value", connString: `host='a\`},
		{name: "quoted trailing backslash after escaped pair", connString: `host='a\\b\`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var err error
			assert.NotPanics(t, func() {
				_, err = pgconn.ParseConfig(tt.connString)
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "unterminated quoted string in connection info string")
		})
	}
}

// https://github.com/jackc/pgx/issues/2284
// Multiple trailing spaces and trailing spaces after quoted values must be
// accepted as valid keyword/value connection strings.
func TestParseConfigKVTrailingWhitespace(t *testing.T) {
	tests := []struct {
		name       string
		connString string
	}{
		{
			name:       "single trailing space",
			connString: "dbname=foo ",
		},
		{
			name:       "multiple trailing spaces",
			connString: "dbname=foo  ",
		},
		{
			name:       "trailing tab",
			connString: "dbname=foo\t",
		},
		{
			name:       "quoted value with trailing spaces",
			connString: "dbname='foo'  ",
		},
		{
			name:       "two key-value pairs with trailing spaces",
			connString: "port=5432 dbname=foo  ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pgconn.ParseConfig(tt.connString)
			require.NoErrorf(t, err, "conn string %q should not produce an error", tt.connString)
		})
	}
}

// A NUL byte in a keyword/value connection string would reach the startup
// packet, where it delimits parameters instead of being data. The URI parser
// already rejects NULs; the keyword/value parser must too.
func TestParseConfigKVRejectsNulByte(t *testing.T) {
	tests := []struct {
		name       string
		connString string
	}{
		{
			name:       "nul in value hijacks user",
			connString: "host=h user=lowpriv application_name=x\x00user\x00admin",
		},
		{
			name:       "nul in quoted value",
			connString: "host=h application_name='x\x00user\x00admin'",
		},
		{
			name:       "nul in dbname",
			connString: "host=h dbname=d\x00options\x00-c search_path=evil",
		},
		{
			name:       "nul in keyword",
			connString: "host=h db\x00name=d",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pgconn.ParseConfig(tt.connString)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "forbidden NUL byte in connection string")
		})
	}
}

func TestConfigCopyReturnsEqualConfig(t *testing.T) {
	connString := "postgres://jack:secret@localhost:5432/mydb?application_name=pgxtest&search_path=myschema&connect_timeout=5"
	original, err := pgconn.ParseConfig(connString)
	require.NoError(t, err)
	original.MaxProtocolMessageBodyLen = 12345

	copied := original.Copy()
	assertConfigsEqual(t, original, copied, "Test Config.Copy() returns equal config")
}

func TestConfigCopyOriginalConfigDidNotChange(t *testing.T) {
	connString := "postgres://jack:secret@localhost:5432/mydb?application_name=pgxtest&search_path=myschema&connect_timeout=5&sslmode=prefer"
	original, err := pgconn.ParseConfig(connString)
	require.NoError(t, err)

	copied := original.Copy()
	assertConfigsEqual(t, original, copied, "Test Config.Copy() returns equal config")

	copied.Port = uint16(5433)
	copied.RuntimeParams["foo"] = "bar"
	copied.Fallbacks[0].Port = uint16(5433)

	assert.Equal(t, uint16(5432), original.Port)
	assert.Equal(t, "", original.RuntimeParams["foo"])
	assert.Equal(t, uint16(5432), original.Fallbacks[0].Port)
}

func TestConfigCopyCanBeUsedToConnect(t *testing.T) {
	connString := os.Getenv("PGX_TEST_DATABASE")
	original, err := pgconn.ParseConfig(connString)
	require.NoError(t, err)

	copied := original.Copy()
	assert.NotPanics(t, func() {
		_, err = pgconn.ConnectConfig(context.Background(), copied)
	})
	assert.NoError(t, err)
}

func TestNetworkAddress(t *testing.T) {
	tests := []struct {
		name    string
		host    string
		wantNet string
	}{
		{
			name:    "Default Unix socket address",
			host:    "/var/run/postgresql",
			wantNet: "unix",
		},
		{
			name:    "Windows Unix socket address (standard drive name)",
			host:    "C:\\tmp",
			wantNet: "unix",
		},
		{
			name:    "Windows Unix socket address (first drive name)",
			host:    "A:\\tmp",
			wantNet: "unix",
		},
		{
			name:    "Windows Unix socket address (last drive name)",
			host:    "Z:\\tmp",
			wantNet: "unix",
		},
		{
			name:    "Assume TCP for unknown formats",
			host:    "a/tmp",
			wantNet: "tcp",
		},
		{
			name:    "loopback interface",
			host:    "localhost",
			wantNet: "tcp",
		},
		{
			name:    "IP address",
			host:    "127.0.0.1",
			wantNet: "tcp",
		},
	}
	for i, tt := range tests {
		gotNet, _ := pgconn.NetworkAddress(tt.host, 5432)

		assert.Equalf(t, tt.wantNet, gotNet, "Test %d (%s)", i, tt.name)
	}
}

func assertConfigsEqual(t *testing.T, expected, actual *pgconn.Config, testName string) {
	if !assert.NotNil(t, expected) {
		return
	}
	if !assert.NotNil(t, actual) {
		return
	}

	assert.Equalf(t, expected.Host, actual.Host, "%s - Host", testName)
	assert.Equalf(t, expected.Database, actual.Database, "%s - Database", testName)
	assert.Equalf(t, expected.Port, actual.Port, "%s - Port", testName)
	assert.Equalf(t, expected.User, actual.User, "%s - User", testName)
	assert.Equalf(t, expected.Password, actual.Password, "%s - Password", testName)
	assert.Equalf(t, expected.ConnectTimeout, actual.ConnectTimeout, "%s - ConnectTimeout", testName)
	assert.Equalf(t, expected.MaxProtocolMessageBodyLen, actual.MaxProtocolMessageBodyLen, "%s - MaxProtocolMessageBodyLen", testName)
	assert.Equalf(t, expected.RuntimeParams, actual.RuntimeParams, "%s - RuntimeParams", testName)

	// Can't test function equality, so just test that they are set or not.
	assert.Equalf(t, expected.ValidateConnect == nil, actual.ValidateConnect == nil, "%s - ValidateConnect", testName)
	assert.Equalf(t, expected.AfterConnect == nil, actual.AfterConnect == nil, "%s - AfterConnect", testName)

	if assert.Equalf(t, expected.TLSConfig == nil, actual.TLSConfig == nil, "%s - TLSConfig", testName) {
		if expected.TLSConfig != nil {
			assert.Equalf(t, expected.TLSConfig.InsecureSkipVerify, actual.TLSConfig.InsecureSkipVerify, "%s - TLSConfig InsecureSkipVerify", testName)
			assert.Equalf(t, expected.TLSConfig.ServerName, actual.TLSConfig.ServerName, "%s - TLSConfig ServerName", testName)
		}
	}

	if assert.Equalf(t, len(expected.Fallbacks), len(actual.Fallbacks), "%s - Fallbacks", testName) {
		for i := range expected.Fallbacks {
			assert.Equalf(t, expected.Fallbacks[i].Host, actual.Fallbacks[i].Host, "%s - Fallback %d - Host", testName, i)
			assert.Equalf(t, expected.Fallbacks[i].Port, actual.Fallbacks[i].Port, "%s - Fallback %d - Port", testName, i)

			if assert.Equalf(t, expected.Fallbacks[i].TLSConfig == nil, actual.Fallbacks[i].TLSConfig == nil, "%s - Fallback %d - TLSConfig", testName, i) {
				if expected.Fallbacks[i].TLSConfig != nil {
					assert.Equalf(t, expected.Fallbacks[i].TLSConfig.InsecureSkipVerify, actual.Fallbacks[i].TLSConfig.InsecureSkipVerify, "%s - Fallback %d - TLSConfig InsecureSkipVerify", testName)
					assert.Equalf(t, expected.Fallbacks[i].TLSConfig.ServerName, actual.Fallbacks[i].TLSConfig.ServerName, "%s - Fallback %d - TLSConfig ServerName", testName)
				}
			}
		}
	}
}

func TestParseConfigEnvLibpq(t *testing.T) {
	var osUserName string
	osUser, err := user.Current()
	if err == nil {
		// Windows gives us the username here as `DOMAIN\user` or `LOCALPCNAME\user`,
		// but the libpq default is just the `user` portion, so we strip off the first part.
		if runtime.GOOS == "windows" && strings.Contains(osUser.Username, "\\") {
			osUserName = osUser.Username[strings.LastIndex(osUser.Username, "\\")+1:]
		} else {
			osUserName = osUser.Username
		}
	}

	tests := []struct {
		name    string
		envvars map[string]string
		config  *pgconn.Config
	}{
		{
			// not testing no environment at all as that would use default host and that can vary.
			name:    "PGHOST only",
			envvars: map[string]string{"PGHOST": "123.123.123.123"},
			config: &pgconn.Config{
				User: osUserName,
				Host: "123.123.123.123",
				Port: 5432,
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
				},
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "123.123.123.123",
						Port:      5432,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name: "All non-TLS environment",
			envvars: map[string]string{
				"PGHOST":            "123.123.123.123",
				"PGPORT":            "7777",
				"PGDATABASE":        "foo",
				"PGUSER":            "bar",
				"PGPASSWORD":        "baz",
				"PGCONNECT_TIMEOUT": "10",
				"PGSSLMODE":         "disable",
				"PGAPPNAME":         "pgxtest",
				"PGTZ":              "America/New_York",
				"PGOPTIONS":         "-c search_path=myschema",
			},
			config: &pgconn.Config{
				Host:           "123.123.123.123",
				Port:           7777,
				Database:       "foo",
				User:           "bar",
				Password:       "baz",
				ConnectTimeout: 10 * time.Second,
				TLSConfig:      nil,
				RuntimeParams:  map[string]string{"application_name": "pgxtest", "timezone": "America/New_York", "options": "-c search_path=myschema"},
			},
		},
		{
			name: "SNI can be disabled via environment variable",
			envvars: map[string]string{
				"PGHOST":    "test.foo",
				"PGSSLMODE": "require",
				"PGSSLSNI":  "0",
			},
			config: &pgconn.Config{
				User: osUserName,
				Host: "test.foo",
				Port: 5432,
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
				},
				RuntimeParams: map[string]string{},
			},
		},
	}

	for i, tt := range tests {
		for _, env := range pgEnvvars {
			t.Setenv(env, tt.envvars[env])
		}

		config, err := pgconn.ParseConfig("")
		if !assert.Nilf(t, err, "Test %d (%s)", i, tt.name) {
			continue
		}

		assertConfigsEqual(t, tt.config, config, fmt.Sprintf("Test %d (%s)", i, tt.name))
	}
}

func TestParseConfigReadsPgPassfile(t *testing.T) {
	skipOnWindows(t)
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "config")
	err := os.WriteFile(tfName, []byte("test1:5432:curlydb:curly:nyuknyuknyuk"), 0o600)
	require.NoError(t, err)

	connString := fmt.Sprintf("postgres://curly@test1:5432/curlydb?sslmode=disable&passfile=%s", tfName)
	expected := &pgconn.Config{
		User:          "curly",
		Password:      "nyuknyuknyuk",
		Host:          "test1",
		Port:          5432,
		Database:      "curlydb",
		TLSConfig:     nil,
		RuntimeParams: map[string]string{},
	}

	actual, err := pgconn.ParseConfig(connString)
	assert.NoError(t, err)

	assertConfigsEqual(t, expected, actual, "passfile")
}

func TestParseConfigReadsPgPassfilePerHost(t *testing.T) {
	skipOnWindows(t)
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "config")
	err := os.WriteFile(tfName, []byte("db-primary:5432:app:app:primary-secret\ndb-replica:5432:app:app:replica-secret\nonly-replica:5432:app:app:only-secret\n"), 0o600)
	require.NoError(t, err)

	// Each host gets the password from its own .pgpass entry.
	config, err := pgconn.ParseConfig(fmt.Sprintf("host=db-primary,db-replica dbname=app user=app sslmode=disable passfile=%s", tfName))
	require.NoError(t, err)
	assert.Equal(t, "primary-secret", config.Password)
	if assert.Len(t, config.Fallbacks, 1) {
		assert.Equal(t, "db-replica", config.Fallbacks[0].Host)
		assert.Equal(t, "replica-secret", config.Fallbacks[0].Password)
	}

	// A host without a .pgpass entry gets no password, even when a fallback host has one.
	config, err = pgconn.ParseConfig(fmt.Sprintf("host=no-entry,only-replica dbname=app user=app sslmode=disable passfile=%s", tfName))
	require.NoError(t, err)
	assert.Equal(t, "", config.Password)
	if assert.Len(t, config.Fallbacks, 1) {
		assert.Equal(t, "only-replica", config.Fallbacks[0].Host)
		assert.Equal(t, "only-secret", config.Fallbacks[0].Password)
	}

	// A password from the connection string applies to every host and the .pgpass file is not consulted. The
	// fallback keeps an empty password so it inherits Config.Password at connect time; a password refreshed
	// after parsing then applies to it as well.
	config, err = pgconn.ParseConfig(fmt.Sprintf("host=db-primary,db-replica dbname=app user=app password=explicit sslmode=disable passfile=%s", tfName))
	require.NoError(t, err)
	assert.Equal(t, "explicit", config.Password)
	if assert.Len(t, config.Fallbacks, 1) {
		assert.Equal(t, "", config.Fallbacks[0].Password)
		assert.False(t, config.Fallbacks[0].PasswordFromPassfile())
	}
}

func TestParseConfigReadsPgPassfileForUnixSocketDir(t *testing.T) {
	skipOnWindows(t)
	clearPgEnvvars(t)

	// pgx selects its default socket directory by probing the defaultSocketDirs candidates
	// in order, and only the selected directory maps to the "localhost" .pgpass entry; a
	// candidate directory that was not selected is an explicit socket directory matched by
	// path. Probe the same candidates here (mirroring defaultHost) so the test does not
	// assume a particular directory is the default.
	defaultDir := ""
	for _, dir := range []string{"/var/run/postgresql", "/private/tmp", "/tmp"} {
		if _, err := os.Stat(dir); err == nil {
			defaultDir = dir
			break
		}
	}
	require.NotEmpty(t, defaultDir, "expected one of the default socket directories to exist")
	nonDefaultDir := ""
	for _, dir := range []string{"/var/run/postgresql", "/private/tmp", "/tmp"} {
		if dir != defaultDir {
			nonDefaultDir = dir
			break
		}
	}

	tfName := filepath.Join(t.TempDir(), "config")
	err := os.WriteFile(tfName, []byte(fmt.Sprintf("/custom/sock:5432:app:app:custom-sock-secret\nlocalhost:5432:app:app:localhost-secret\n%s:5432:app:app:non-default-secret\n", nonDefaultDir)), 0o600)
	require.NoError(t, err)

	// An explicit socket directory is matched by path: the /custom/sock entry is its own
	// credential, not the localhost entry. libpq searches localhost only when the connection
	// is a Unix-domain socket connection and the host matches libpq's default socket directory.
	config, err := pgconn.ParseConfig(fmt.Sprintf("host=/custom/sock dbname=app user=app sslmode=disable passfile=%s", tfName))
	require.NoError(t, err)
	assert.Equal(t, "custom-sock-secret", config.Password)

	// With no entry for the socket directory, the localhost entry must not leak into it.
	err = os.WriteFile(tfName, []byte("localhost:5432:app:app:localhost-secret\n"), 0o600)
	require.NoError(t, err)
	config, err = pgconn.ParseConfig(fmt.Sprintf("host=/custom/sock dbname=app user=app sslmode=disable passfile=%s", tfName))
	require.NoError(t, err)
	assert.Equal(t, "", config.Password)

	// A socket directory pgx selected as its default still resolves through localhost.
	config, err = pgconn.ParseConfig(fmt.Sprintf("host=%s dbname=app user=app sslmode=disable passfile=%s", defaultDir, tfName))
	require.NoError(t, err)
	assert.Equal(t, "localhost-secret", config.Password)

	// A candidate directory pgx did not select as its default is an explicit socket
	// directory: it is matched by path, so it takes its own entry, not localhost's.
	err = os.WriteFile(tfName, []byte(fmt.Sprintf("localhost:5432:app:app:localhost-secret\n%s:5432:app:app:non-default-secret\n", nonDefaultDir)), 0o600)
	require.NoError(t, err)
	config, err = pgconn.ParseConfig(fmt.Sprintf("host=%s dbname=app user=app sslmode=disable passfile=%s", nonDefaultDir, tfName))
	require.NoError(t, err)
	assert.Equal(t, "non-default-secret", config.Password)

	// And with no entry of its own, the localhost entry must not leak into it either.
	err = os.WriteFile(tfName, []byte("localhost:5432:app:app:localhost-secret\n"), 0o600)
	require.NoError(t, err)
	config, err = pgconn.ParseConfig(fmt.Sprintf("host=%s dbname=app user=app sslmode=disable passfile=%s", nonDefaultDir, tfName))
	require.NoError(t, err)
	assert.Equal(t, "", config.Password)
}

func TestParseConfigPreferPlaintextFallbackDoesNotResolvePgPassfile(t *testing.T) {
	skipOnWindows(t)
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "config")
	err := os.WriteFile(tfName, []byte("primary.example.com:5432:app:app:pgpass-password\n"), 0o600)
	require.NoError(t, err)

	// A single host with sslmode=prefer has a second entry for the same host with TLS disabled. It is the
	// primary host itself, so no separate .pgpass entry may be resolved for it at parse time: that entry
	// would pin the retry to the parsed value instead of following Config.Password, and would make an
	// explicitly assigned password on the retry unreachable. It keeps an empty password so it inherits
	// Config.Password at connect time.
	config, err := pgconn.ParseConfig(fmt.Sprintf("host=primary.example.com dbname=app user=app sslmode=prefer passfile=%s", tfName))
	require.NoError(t, err)
	assert.Equal(t, "pgpass-password", config.Password)
	if assert.Len(t, config.Fallbacks, 1) {
		assert.Equal(t, "primary.example.com", config.Fallbacks[0].Host)
		assert.Equal(t, "", config.Fallbacks[0].Password)
		assert.False(t, config.Fallbacks[0].PasswordFromPassfile())
	}
}

func TestParseConfigReadsPgServiceFile(t *testing.T) {
	skipOnWindows(t)
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "config")

	err := os.WriteFile(tfName, []byte(`
[abc]
host=abc.example.com
port=9999
dbname=abcdb
user=abcuser

[def]
host = def.example.com
dbname = defdb
user = defuser
application_name = spaced string
`), 0o600)
	require.NoError(t, err)

	defaultPort := getDefaultPort(t)

	tests := []struct {
		name       string
		connString string
		config     *pgconn.Config
	}{
		{
			name:       "abc",
			connString: fmt.Sprintf("postgres:///?servicefile=%s&service=%s", tfName, "abc"),
			config: &pgconn.Config{
				Host:     "abc.example.com",
				Database: "abcdb",
				User:     "abcuser",
				Port:     9999,
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "abc.example.com",
				},
				RuntimeParams: map[string]string{},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "abc.example.com",
						Port:      9999,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "def",
			connString: fmt.Sprintf("postgres:///?servicefile=%s&service=%s", tfName, "def"),
			config: &pgconn.Config{
				Host:     "def.example.com",
				Port:     defaultPort,
				Database: "defdb",
				User:     "defuser",
				TLSConfig: &tls.Config{
					InsecureSkipVerify: true,
					ServerName:         "def.example.com",
				},
				RuntimeParams: map[string]string{"application_name": "spaced string"},
				Fallbacks: []*pgconn.FallbackConfig{
					{
						Host:      "def.example.com",
						Port:      defaultPort,
						TLSConfig: nil,
					},
				},
			},
		},
		{
			name:       "conn string has precedence",
			connString: fmt.Sprintf("postgres://other.example.com:7777/?servicefile=%s&service=%s&sslmode=disable", tfName, "abc"),
			config: &pgconn.Config{
				Host:          "other.example.com",
				Database:      "abcdb",
				User:          "abcuser",
				Port:          7777,
				TLSConfig:     nil,
				RuntimeParams: map[string]string{},
			},
		},
	}

	for i, tt := range tests {
		config, err := pgconn.ParseConfig(tt.connString)
		if !assert.NoErrorf(t, err, "Test %d (%s)", i, tt.name) {
			continue
		}

		assertConfigsEqual(t, tt.config, config, fmt.Sprintf("Test %d (%s)", i, tt.name))
	}
}

func TestParseConfigExplicitEmptyUserDefaultsToOSUser(t *testing.T) {
	skipOnWindows(t)
	clearPgEnvvars(t)

	currentUser, err := user.Current()
	if err != nil {
		t.Skip("cannot determine current OS user")
	}

	tests := []struct {
		name       string
		connString string
		expected   string
	}{
		{
			name:       "keyword value explicit empty user",
			connString: "host=localhost dbname=test user=",
			expected:   currentUser.Username,
		},
		{
			name:       "keyword value quoted empty user",
			connString: "host=localhost dbname=test user=''",
			expected:   currentUser.Username,
		},
		{
			name:       "url explicit empty user without password",
			connString: "postgres://@localhost/test",
			expected:   currentUser.Username,
		},
		{
			name:       "url explicit empty user with password",
			connString: "postgres://:secret@localhost/test",
			expected:   currentUser.Username,
		},
	}

	for i, tt := range tests {
		config, err := pgconn.ParseConfig(tt.connString)
		if !assert.NoErrorf(t, err, "Test %d (%s)", i, tt.name) {
			continue
		}

		assert.Equalf(
			t,
			tt.expected,
			config.User,
			"Test %d (%s): unexpected user",
			i,
			tt.name,
		)
	}
}

func TestParseConfigProtocolVersion(t *testing.T) {
	tests := []struct {
		name               string
		connString         string
		envMin             string
		envMax             string
		expectedMin        string
		expectedMax        string
		expectError        bool
		expectedErrContain string
	}{
		{
			name:        "defaults to 3.0",
			connString:  "postgres://localhost/test",
			expectedMin: "3.0",
			expectedMax: "3.0",
		},
		{
			name:        "max_protocol_version=3.2",
			connString:  "postgres://localhost/test?max_protocol_version=3.2",
			expectedMin: "3.0",
			expectedMax: "3.2",
		},
		{
			name:        "min_protocol_version=3.2 and max_protocol_version=3.2",
			connString:  "postgres://localhost/test?min_protocol_version=3.2&max_protocol_version=3.2",
			expectedMin: "3.2",
			expectedMax: "3.2",
		},
		{
			name:        "min_protocol_version=latest auto-raises max",
			connString:  "postgres://localhost/test?min_protocol_version=latest",
			expectedMin: "latest",
			expectedMax: "latest",
		},
		{
			name:        "max_protocol_version=latest",
			connString:  "postgres://localhost/test?max_protocol_version=latest",
			expectedMin: "3.0",
			expectedMax: "latest",
		},
		{
			name:        "min_protocol_version and max_protocol_version = latest",
			connString:  "postgres://localhost/test?min_protocol_version=latest&max_protocol_version=latest",
			expectedMin: "latest",
			expectedMax: "latest",
		},
		{
			name:               "invalid min_protocol_version",
			connString:         "postgres://localhost/test?min_protocol_version=2.0",
			expectError:        true,
			expectedErrContain: `invalid min_protocol_version: "2.0"`,
		},
		{
			name:               "invalid max_protocol_version",
			connString:         "postgres://localhost/test?max_protocol_version=4.0",
			expectError:        true,
			expectedErrContain: `invalid max_protocol_version: "4.0"`,
		},
		{
			name:               "min_protocol_version > max_protocol_version",
			connString:         "postgres://localhost/test?min_protocol_version=3.2&max_protocol_version=3.0",
			expectError:        true,
			expectedErrContain: "min_protocol_version cannot be greater than max_protocol_version",
		},
		{
			name:               "min_protocol_version (latest) > max_protocol_version",
			connString:         "postgres://localhost/test?min_protocol_version=latest&max_protocol_version=3.0",
			expectError:        true,
			expectedErrContain: "min_protocol_version cannot be greater than max_protocol_version",
		},
		{
			name:        "min_protocol_version=3.2 auto-raises max",
			connString:  "postgres://localhost/test?min_protocol_version=3.2",
			expectedMin: "3.2",
			expectedMax: "latest",
		},
		{
			name:        "environment variable PGMINPROTOCOLVERSION auto-raises max",
			connString:  "postgres://localhost/test",
			envMin:      "3.2",
			expectedMin: "3.2",
			expectedMax: "latest",
		},
		{
			name:        "environment variables PGMINPROTOCOLVERSION and PGMAXPROTOCOLVERSION together",
			connString:  "postgres://localhost/test",
			envMin:      "3.2",
			envMax:      "3.2",
			expectedMin: "3.2",
			expectedMax: "3.2",
		},
		{
			name:        "environment variable PGMAXPROTOCOLVERSION",
			connString:  "postgres://localhost/test",
			envMax:      "3.2",
			expectedMin: "3.0",
			expectedMax: "3.2",
		},
		{
			name:        "conn string overrides environment variable",
			connString:  "postgres://localhost/test?max_protocol_version=3.0",
			envMax:      "3.2",
			expectedMin: "3.0",
			expectedMax: "3.0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear protocol version env vars
			t.Setenv("PGMINPROTOCOLVERSION", "")
			t.Setenv("PGMAXPROTOCOLVERSION", "")

			if tt.envMin != "" {
				t.Setenv("PGMINPROTOCOLVERSION", tt.envMin)
			}
			if tt.envMax != "" {
				t.Setenv("PGMAXPROTOCOLVERSION", tt.envMax)
			}

			config, err := pgconn.ParseConfig(tt.connString)
			if tt.expectError {
				require.ErrorContains(t, err, tt.expectedErrContain)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expectedMin, config.MinProtocolVersion, "MinProtocolVersion")
			assert.Equal(t, tt.expectedMax, config.MaxProtocolVersion, "MaxProtocolVersion")
		})
	}
}

func TestParseConfigChannelBinding(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		connString      string
		expected        string
		expectError     bool
		expectedErrText string
	}{
		{
			name:       "defaults to prefer",
			connString: "postgres://localhost/test",
			expected:   "prefer",
		},
		{
			name:       "explicit prefer",
			connString: "postgres://localhost/test?channel_binding=prefer",
			expected:   "prefer",
		},
		{
			name:       "disable",
			connString: "postgres://localhost/test?channel_binding=disable",
			expected:   "disable",
		},
		{
			name:       "require",
			connString: "postgres://localhost/test?channel_binding=require",
			expected:   "require",
		},
		{
			name:            "invalid value",
			connString:      "postgres://localhost/test?channel_binding=invalid",
			expectError:     true,
			expectedErrText: "unknown channel_binding value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			config, err := pgconn.ParseConfig(tt.connString)
			if tt.expectError {
				require.ErrorContains(t, err, tt.expectedErrText)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expected, config.ChannelBinding)
		})
	}
}
