package pgconn

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
)

func negotiateTLS(ctx context.Context, conn net.Conn, config *tls.Config, negotiation string, allowPlain bool, phase *string) (net.Conn, error) {
	return negotiateTLSWithProvider(ctx, conn, func(context.Context) (*tls.Config, error) { return config, nil }, negotiation, allowPlain, phase)
}

func negotiateTLSWithProvider(ctx context.Context, conn net.Conn, load func(context.Context) (*tls.Config, error), negotiation string, allowPlain bool, phase *string) (net.Conn, error) {
	if negotiation != "direct" {
		if err := binary.Write(conn, binary.BigEndian, []int32{8, 80877103}); err != nil {
			return nil, err
		}
		var b [1]byte
		if _, err := io.ReadFull(conn, b[:]); err != nil {
			return nil, err
		}
		if b[0] == 'N' && allowPlain {
			return conn, nil
		}
		if b[0] != 'S' {
			return nil, errors.New("server refused or sent invalid TLS negotiation response")
		}
	}
	*phase = "tls-config"
	config, err := load(ctx)
	if err != nil {
		return nil, err
	}
	*phase = "tls-handshake"
	tc := tls.Client(conn, config)
	if err := tc.HandshakeContext(ctx); err != nil {
		return nil, err
	}
	if negotiation == "direct" && tc.ConnectionState().NegotiatedProtocol != "postgresql" {
		return nil, errors.New("direct TLS requires postgresql ALPN")
	}
	return tc, nil
}

func (s *connectSettings) tlsConfig(ctx context.Context, info ConnectionInfo) (*tls.Config, error) {
	v := s.values
	var material TLSMaterial
	var err error
	if s.options.TLSProvider != nil {
		material, err = s.options.TLSProvider(ctx, info)
		if err != nil {
			return nil, err
		}
	}

	// Keep the material loaded for this attempt for later cancellation requests.
	c := &tls.Config{
		InsecureSkipVerify: true,
		MinVersion:         s.tlsMinVersion,
		MaxVersion:         s.tlsMaxVersion,
	}
	if material.RootCAs != nil {
		c.RootCAs = material.RootCAs.Clone()
	} else if path := v["sslrootcert"]; path != "" {
		c.RootCAs, err = loadRootCAs(path)
		if err != nil {
			return nil, err
		}
	}
	// Check roots only when TLS is used. A Unix socket in the same host list
	// can be selected without loading any TLS material.
	mode := v["sslmode"]
	if c.RootCAs == nil {
		switch mode {
		case "verify-full":
			return nil, errors.New("sslmode=verify-full requires trusted roots from an sslrootcert file, sslrootcert=system, or TLSProvider")
		case "verify-ca":
			return nil, errors.New("sslmode=verify-ca requires trusted roots from an sslrootcert file or TLSProvider")
		}
	}
	if v["sslcertmode"] != "disable" {
		c.Certificates = material.Certificates
		cert, key := v["sslcert"], v["sslkey"]
		if c.Certificates == nil && (cert != "" || key != "") {
			if cert == "" || key == "" {
				return nil, errors.New(`both "sslcert" and "sslkey" are required`)
			}
			var opts ParseConfigOptions
			if s.options.GetSSLPassword != nil {
				opts.GetSSLPassword = func(context.Context) string { return s.options.GetSSLPassword(ctx) }
			}
			pair, _, err := loadClientCertificate(cert, key, v["sslpassword"], opts)
			if err != nil {
				return nil, err
			}
			c.Certificates = []tls.Certificate{pair}
		}
	}

	host := info.Host
	if host == "" {
		host = s.hostAddress(info)
	}
	// A zone names a local interface and never appears in a certificate.
	// Go versions before 1.27 do not ignore it during verification.
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.WithZone("").String()
	}
	if s.values["sslsni"] == "1" && net.ParseIP(host) == nil {
		c.ServerName = host
	}
	if s.values["sslnegotiation"] == "direct" {
		c.NextProtos = []string{"postgresql"}
	}
	verify := mode == "verify-full" || mode == "verify-ca" || mode == "require" && c.RootCAs != nil
	if verify {
		c.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("missing server certificate")
			}
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			vo := x509.VerifyOptions{Roots: c.RootCAs, Intermediates: intermediates}
			if mode == "verify-full" {
				vo.DNSName = host
			}
			if _, err := cs.PeerCertificates[0].Verify(vo); err != nil {
				return err
			}
			if material.VerifyConnection != nil {
				return material.VerifyConnection(cs)
			}
			return nil
		}
	} else {
		c.VerifyConnection = material.VerifyConnection
	}
	return c, nil
}

func (s *connectSettings) hostAddress(info ConnectionInfo) string {
	h, _, _ := net.SplitHostPort(info.Address)
	return h
}
