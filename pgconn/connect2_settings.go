package pgconn

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	mathrand "math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgpassfile"
	"github.com/jackc/pgx/v5/pgproto3"
)

type logicalHost struct {
	name, address, password string
	port                    uint16
	passwordProvided        bool
}
type connectSettings struct {
	values        map[string]string
	hosts         []logicalHost
	timeout       time.Duration
	tlsMinVersion uint16
	tlsMaxVersion uint16
	options       ConnectOptions2
	passfileErr   error          // why an existing password file was ignored
	random        *mathrand.Rand // optional deterministic source for protocol fixtures
}

var (
	connect2Keys            = strings.Fields(`host hostaddr port database user password passfile connect_timeout keepalives sslmode sslnegotiation sslcert sslcertmode sslcompression sslkey sslrootcert sslpassword sslsni ssl_min_protocol_version ssl_max_protocol_version target_session_attrs load_balance_hosts channel_binding require_auth min_protocol_version max_protocol_version service servicefile options application_name fallback_application_name client_encoding timezone krbsrvname krbspn gssencmode gssdelegation`)
	unsupportedConnect2Keys = strings.Fields(`keepalives_idle keepalives_interval keepalives_count tcp_user_timeout requirepeer sslcrl sslcrldir sslkeylogfile gsslib replication requirepass scram_client_key scram_server_key oauth_issuer oauth_client_id oauth_client_secret oauth_scope oauth_ca_file`)
)

func validateConnect2Keys(values map[string]string) error {
	for k, v := range values {
		if strings.IndexByte(v, 0) >= 0 {
			return errors.New("NUL in connection parameter")
		}
		if slices.Contains(unsupportedConnect2Keys, k) {
			return fmt.Errorf("unsupported connection parameter %q", k)
		}
		if !slices.Contains(connect2Keys, k) {
			return fmt.Errorf("unknown connection parameter %q; use options for server settings", k)
		}
	}
	return nil
}

func parseConnect2EnvSettings() map[string]string {
	env := parseEnvSettings()
	// Preserve empty values until after precedence is resolved. Each setting
	// has its own rules for whether an explicit empty value is valid.
	for name, key := range map[string]string{
		"PGHOSTADDR":              "hostaddr",
		"PGLOADBALANCEHOSTS":      "load_balance_hosts",
		"PGCLIENTENCODING":        "client_encoding",
		"PGSSLMINPROTOCOLVERSION": "ssl_min_protocol_version",
		"PGSSLMAXPROTOCOLVERSION": "ssl_max_protocol_version",
		"PGKRBSRVNAME":            "krbsrvname",
		"PGGSSDELEGATION":         "gssdelegation",
		"PGGSSENCMODE":            "gssencmode",
		"PGSSLCOMPRESSION":        "sslcompression",
	} {
		if value, present := os.LookupEnv(name); present {
			env[key] = value
		}
	}

	// Reject requests for unsupported features only under their actual libpq
	// environment names. Many connection parameters have no environment name.
	for name, key := range map[string]string{
		"PGREQUIREPEER": "requirepeer",
		"PGSSLCRL":      "sslcrl",
		"PGSSLCRLDIR":   "sslcrldir",
		"PGGSSLIB":      "gsslib",
		"PGOAUTHCAFILE": "oauth_ca_file",
	} {
		if value := os.Getenv(name); value != "" {
			env[key] = value
		}
	}
	return env
}

func resolveConnectSettings(connString string, opts ConnectOptions2) (*connectSettings, error) {
	// Check the caller's allow-list before defaultSettings accesses the filesystem.
	// The keyword parser drops empty user values, so check them while parsing.
	if opts.ConnStringAllowedKeys != nil && !strings.HasPrefix(connString, "postgres://") && !strings.HasPrefix(connString, "postgresql://") {
		allowedSet := make(map[string]bool, len(opts.ConnStringAllowedKeys))
		for _, k := range opts.ConnStringAllowedKeys {
			allowedSet[canonicalConnStringKey(k)] = true
		}
		var keyError error
		if _, err := parseKeywordValueSettingsChecked(connString, func(k string) error {
			if !allowedSet[k] {
				keyError = fmt.Errorf("connection string key %q is not in ConnStringAllowedKeys", k)
				return keyError
			}
			return nil
		}); err != nil {
			if keyError != nil {
				return nil, keyError
			}
			return nil, errors.New("invalid connection string syntax")
		}
	}
	explicit, err := parseConnectionString(connString, opts.ConnStringAllowedKeys)
	if err != nil {
		// The new API never retains or formats the original credential-bearing
		// string in an exported error. Parser details may quote malformed values.
		var parseErr *ParseConfigError
		if errors.As(err, &parseErr) {
			return nil, errors.New(parseErr.msg)
		}
		return nil, errors.New("invalid connection string")
	}
	if err = validateConnect2Keys(explicit); err != nil {
		return nil, err
	}
	defaults, env := defaultSettings(), parseConnect2EnvSettings()
	inputs := mergeSettings(env, explicit)
	if name := inputs["service"]; name != "" {
		path := inputs["servicefile"]
		if path == "" {
			path = defaults["servicefile"]
			if _, e := os.Stat(path); os.IsNotExist(e) && os.Getenv("PGSYSCONFDIR") != "" {
				path = filepath.Join(os.Getenv("PGSYSCONFDIR"), "pg_service.conf")
			}
		}
		service, e := parseServiceSettings(path, name)
		if e != nil {
			return nil, e
		}
		if e = validateConnect2Keys(service); e != nil {
			return nil, fmt.Errorf("invalid service settings: %w", e)
		}
		inputs = mergeSettings(env, service, explicit)
	}
	if err = validateConnect2Keys(inputs); err != nil {
		return nil, err
	}
	v := mergeSettings(defaults, inputs)
	// Empty file names select the default locations.
	for _, key := range []string{"passfile", "sslrootcert", "sslcert", "sslkey"} {
		if v[key] == "" {
			v[key] = defaults[key]
		}
	}
	if v["user"] == "" {
		v["user"] = osUserSettings()["user"]
	}
	if v["user"] == "" {
		return nil, errors.New("user is required")
	}
	if v["database"] == "" {
		v["database"] = v["user"]
	}
	if v["application_name"] == "" {
		v["application_name"] = v["fallback_application_name"]
	}
	for k, d := range map[string]string{
		"sslmode": "prefer", "sslcertmode": "allow", "sslnegotiation": "postgres", "sslsni": "1",
		"channel_binding": "prefer", "load_balance_hosts": "disable", "target_session_attrs": "any",
		"min_protocol_version": "3.0", "keepalives": "1",
	} {
		if _, present := v[k]; !present {
			v[k] = d
		}
	}
	if _, err := parseSSLCertMode(v["sslcertmode"]); err != nil {
		return nil, errors.New("invalid sslcertmode")
	}
	if mode, ok := v["gssencmode"]; ok && mode != "disable" {
		return nil, errors.New("only gssencmode=disable is supported")
	}
	if delegation, ok := v["gssdelegation"]; ok && delegation != "0" {
		return nil, errors.New("only gssdelegation=0 is supported")
	}
	if compression, ok := v["sslcompression"]; ok && compression != "0" {
		return nil, errors.New("only sslcompression=0 is supported")
	}
	if v["sslrootcert"] == "system" {
		if mode, ok := inputs["sslmode"]; ok && mode != "verify-full" {
			return nil, errors.New("sslrootcert=system requires sslmode=verify-full")
		}
		v["sslmode"] = "verify-full"
	}
	for k, valid := range map[string][]string{
		"keepalives":           {"0", "1"},
		"sslmode":              {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"},
		"sslnegotiation":       {"postgres", "direct"},
		"sslsni":               {"", "0", "1"},
		"channel_binding":      {"disable", "prefer", "require"},
		"target_session_attrs": {"any", "read-write", "read-only", "primary", "standby", "prefer-standby"},
		"load_balance_hosts":   {"disable", "random"},
	} {
		if !slices.Contains(valid, v[k]) {
			return nil, fmt.Errorf("invalid %s", k)
		}
	}
	if v["sslnegotiation"] == "direct" && slices.Contains([]string{"disable", "allow", "prefer"}, v["sslmode"]) {
		return nil, errors.New("direct TLS requires sslmode=require, verify-ca, or verify-full")
	}
	if _, err = parseRequireAuth(v["require_auth"]); err != nil {
		return nil, err
	}
	// The shared legacy parser treats "" as protocol 3.0. Connect2 only
	// defaults omitted protocol versions.
	for _, key := range []string{"min_protocol_version", "max_protocol_version"} {
		if value, present := v[key]; present && value == "" {
			return nil, fmt.Errorf("invalid %s", key)
		}
	}
	min, err := parseProtocolVersion(v["min_protocol_version"])
	if err != nil {
		return nil, err
	}
	if _, present := v["max_protocol_version"]; !present {
		v["max_protocol_version"] = "3.0"
		if min > pgproto3.ProtocolVersion30 {
			v["max_protocol_version"] = "latest"
		}
	}
	max, err := parseProtocolVersion(v["max_protocol_version"])
	if err != nil {
		return nil, err
	}
	if min > max {
		return nil, errors.New("min_protocol_version exceeds max_protocol_version")
	}
	if v["client_encoding"] == "auto" {
		return nil, errors.New("client_encoding=auto is unsupported; supply an explicit encoding")
	}
	if opts.MaxProtocolMessageBodyLen < 0 {
		return nil, errors.New("negative MaxProtocolMessageBodyLen")
	}
	s := &connectSettings{values: v, options: opts}
	var ok bool
	s.tlsMinVersion, ok = parseTLSVersion(v["ssl_min_protocol_version"], tls.VersionTLS12)
	if !ok {
		return nil, errors.New("invalid ssl_min_protocol_version")
	}
	s.tlsMaxVersion, ok = parseTLSVersion(v["ssl_max_protocol_version"], 0)
	if !ok {
		return nil, errors.New("invalid ssl_max_protocol_version")
	}
	if s.tlsMaxVersion != 0 && s.tlsMinVersion > s.tlsMaxVersion {
		return nil, errors.New("TLS minimum exceeds maximum")
	}
	if t := v["connect_timeout"]; t != "" {
		n, e := strconv.ParseInt(strings.TrimSpace(t), 10, 32)
		if e != nil {
			return nil, errors.New("invalid connect_timeout")
		}
		if n > 0 {
			if n < 2 {
				n = 2
			}
			s.timeout = time.Duration(n) * time.Second
		}
	}
	names := strings.Split(v["host"], ",")
	addresses := strings.Split(v["hostaddr"], ",")
	if v["hostaddr"] != "" && inputs["host"] == "" {
		names = make([]string, len(addresses))
	}
	if v["hostaddr"] != "" && len(addresses) != len(names) {
		return nil, errors.New("host and hostaddr lists have different lengths")
	}
	ports := strings.Split(v["port"], ",")
	if len(ports) != 1 && len(ports) != len(names) {
		return nil, errors.New("host and port lists have different lengths")
	}
	for i, name := range names {
		addr := ""
		if v["hostaddr"] != "" {
			addr = addresses[i]
			if addr != "" && !isIPAddress(addr) {
				return nil, errors.New("hostaddr must be a numeric IP address")
			}
		}
		if name == "" && addr == "" {
			name = defaults["host"]
		}
		portText := ports[0]
		if len(ports) > 1 {
			portText = ports[i]
		}
		if portText == "" {
			portText = defaultPort
		}
		port, e := parsePort(portText)
		if e != nil {
			return nil, errors.New("invalid port")
		}
		s.hosts = append(s.hosts, logicalHost{name: name, address: addr, port: port, password: v["password"]})
	}
	// libpq resolves all password-file entries once per operation, before dialing.
	if v["password"] == "" && opts.PasswordProvider == nil {
		pf, e := readPasswordFile(v["passfile"])
		if e != nil {
			// The server may not request a password, so an unusable file is not an
			// input error. As in libpq, a missing file is not reported at all.
			if !errors.Is(e, fs.ErrNotExist) {
				s.passfileErr = fmt.Errorf("password file %q ignored: %w", v["passfile"], e)
			}
			return s, nil
		}
		for i := range s.hosts {
			h := &s.hosts[i]
			name := h.name
			if name == "" {
				name = h.address
			}
			// Only the default socket directory matches localhost. Other
			// socket names can have their own credentials in the same file.
			if name == defaults["host"] {
				name = "localhost"
			}
			h.password = pf.FindPassword(name, strconv.Itoa(int(h.port)), v["database"], v["user"])
		}
	}
	return s, nil
}

// readPasswordFile applies libpq's file type and permission checks. Errors omit
// the path, which the caller adds.
func readPasswordFile(path string) (*pgpassfile.Passfile, error) {
	fi, err := os.Stat(path)
	if err == nil {
		if !fi.Mode().IsRegular() {
			return nil, errors.New("not a regular file")
		}
		if runtime.GOOS != "windows" && fi.Mode().Perm()&0o077 != 0 {
			return nil, errors.New("group or world access; permissions should be 0600 or less")
		}
		var pf *pgpassfile.Passfile
		if pf, err = pgpassfile.ReadPassfile(path); err == nil {
			return pf, nil
		}
	}
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		err = pathErr.Err
	}
	return nil, err
}

// isIPAddress also accepts an IPv6 zone, which link-local addresses need and net.ParseIP rejects.
func isIPAddress(s string) bool {
	_, err := netip.ParseAddr(s)
	return err == nil
}

func parseTLSVersion(value string, defaultVersion uint16) (uint16, bool) {
	switch strings.ToUpper(value) {
	case "":
		return defaultVersion, true
	case "TLSV1":
		return tls.VersionTLS10, true
	case "TLSV1.1":
		return tls.VersionTLS11, true
	case "TLSV1.2":
		return tls.VersionTLS12, true
	case "TLSV1.3":
		return tls.VersionTLS13, true
	default:
		return 0, false
	}
}
