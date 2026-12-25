package pgconn

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// https://github.com/jackc/pgx/security/advisories/GHSA-w722-7wvf-5whx
func TestParseConfigVerifyCAWithoutRootsVerifiesHostName(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" || runtime.GOOS == "ios" {
		t.Skipf("SSL_CERT_FILE does not replace the system roots on %s", runtime.GOOS)
	}

	const childEnv = "PGX_TEST_VERIFY_CA_SYSTEM_ROOTS"
	if os.Getenv(childEnv) == "" {
		// Go loads the system roots once per process. Run the checks in a child process whose only system root is
		// the test certificate.
		dir := t.TempDir()
		certPEM, _, _ := connect2Certificate(t, "db.example")
		rootFile := filepath.Join(dir, "roots.pem")
		require.NoError(t, os.WriteFile(rootFile, certPEM, 0o600))

		cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Env = append(os.Environ(), childEnv+"=1", "SSL_CERT_FILE="+rootFile, "SSL_CERT_DIR="+dir, "HOME="+dir)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		require.Contains(t, string(out), "--- PASS: "+t.Name())
		return
	}

	rootFile := os.Getenv("SSL_CERT_FILE")
	connect2TestEnv(t)

	certPEM, err := os.ReadFile(rootFile)
	require.NoError(t, err)
	block, _ := pem.Decode(certPEM)
	require.NotNil(t, block)

	// verify parses connString and checks the db.example certificate the way the TLS handshake would.
	verify := func(connString string, modify func(*tls.Config)) error {
		config, err := ParseConfig(connString)
		require.NoError(t, err)
		require.True(t, config.TLSConfig.InsecureSkipVerify)
		require.NotNil(t, config.TLSConfig.VerifyPeerCertificate)
		if modify != nil {
			modify(config.TLSConfig)
		}
		return config.TLSConfig.VerifyPeerCertificate([][]byte{block.Bytes}, nil)
	}

	// With only the system roots, the certificate must match the host name.
	err = verify("host=other.example user=test sslmode=verify-ca", nil)
	var hostnameErr x509.HostnameError
	require.ErrorAs(t, err, &hostnameErr)
	require.ErrorContains(t, err, "sslmode=verify-ca without a root certificate")
	require.NoError(t, verify("host=db.example user=test sslmode=verify-ca", nil))

	// The host name is verified even when it is not sent as SNI.
	require.ErrorAs(t, verify("host=other.example user=test sslmode=verify-ca sslsni=0", nil), &hostnameErr)
	require.NoError(t, verify("host=db.example user=test sslmode=verify-ca sslsni=0", nil))

	// As with verify-full, ServerName overrides the name to verify.
	require.NoError(t, verify("host=other.example user=test sslmode=verify-ca", func(c *tls.Config) { c.ServerName = "db.example" }))
	require.ErrorAs(t, verify("host=db.example user=test sslmode=verify-ca", func(c *tls.Config) { c.ServerName = "other.example" }), &hostnameErr)

	// With configured roots, verify-ca ignores the host name.
	require.NoError(t, verify("host=other.example user=test sslmode=verify-ca sslrootcert="+rootFile, nil))
	require.NoError(t, verify("host=other.example user=test sslmode=require sslrootcert="+rootFile, nil))
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(certPEM))
	require.NoError(t, verify("host=other.example user=test sslmode=verify-ca", func(c *tls.Config) { c.RootCAs = pool }))
}
