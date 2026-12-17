package redis

import (
	"bytes"
	"crypto/tls"
	"slices"
	"strings"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// Options combines bounded broadcasting limits with explicitly addressed native
// Redis options. New snapshots mutable TLS data; opaque keys/caches and callbacks
// stay borrowed, immutable/concurrency-safe, and cooperative with cancellation.
type Options struct {
	Fanout        broadcast.FanoutOptions // Fanout requires an explicit namespace.
	ClientOptions sdk.Options             // ClientOptions requires Addr; no localhost default.
}

// normalize rejects options incompatible with owned single-session lifecycles.
func normalize(o Options) (Options, error) {
	var err error
	o.Fanout, err = o.Fanout.Normalize()
	if err != nil {
		return o, err
	}
	n := o.ClientOptions
	if strings.TrimSpace(n.Addr) == "" || n.DB < 0 || n.StreamingCredentialsProvider != nil || n.CredentialsProvider != nil || n.Limiter != nil || n.PushNotificationProcessor != nil {
		return o, broadcast.ErrInvalidOptions
	}
	if n.MaintNotificationsConfig != nil && n.MaintNotificationsConfig.Mode == maintnotifications.ModeEnabled {
		return o, broadcast.ErrInvalidOptions
	}
	if n.TLSConfig != nil {
		if n.TLSConfig.InsecureSkipVerify {
			return o, broadcast.ErrInvalidOptions
		}
		n.TLSConfig = cloneTLS(n.TLSConfig)
	}
	// These fields are driver-owned, irrespective of native zero/default values.
	n.Protocol = 2
	n.MaxRetries = -1
	n.DialerRetries = 1
	n.PoolSize = 1
	n.MaxActiveConns = 1
	n.MaxIdleConns = 1
	n.MinIdleConns = 0
	n.MaxConcurrentDials = 1
	n.ContextTimeoutEnabled = true
	n.ReadTimeout = o.Fanout.Timeout
	n.WriteTimeout = o.Fanout.Timeout
	n.DialTimeout = o.Fanout.Timeout
	n.PoolTimeout = o.Fanout.Timeout
	n.ReadBufferSize = 4096
	n.WriteBufferSize = 4096
	n.ConnMaxIdleTime = -1
	n.ConnMaxLifetime = 0
	n.ConnMaxLifetimeJitter = 0
	n.DisableIdentity = true
	n.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	o.ClientOptions = n
	return o, nil
}

// cloneCertificate snapshots mutable wire representations; parsed Leaf and
// PrivateKey are borrowed immutable crypto objects, not copied mutexes.
func cloneCertificate(c tls.Certificate) tls.Certificate {
	c.Certificate = slices.Clone(c.Certificate)
	for i := range c.Certificate {
		c.Certificate[i] = bytes.Clone(c.Certificate[i])
	}
	c.OCSPStaple = bytes.Clone(c.OCSPStaple)
	c.SignedCertificateTimestamps = slices.Clone(c.SignedCertificateTimestamps)
	for i := range c.SignedCertificateTimestamps {
		c.SignedCertificateTimestamps[i] = bytes.Clone(c.SignedCertificateTimestamps[i])
	}
	c.SupportedSignatureAlgorithms = slices.Clone(c.SupportedSignatureAlgorithms)
	return c
}

// cloneTLS preserves verification while snapshotting exposed mutable collections.
//
//nolint:staticcheck // Snapshot the deprecated NameToCertificate map if a caller supplies it.
func cloneTLS(c *tls.Config) *tls.Config {
	n := c.Clone()
	if c.RootCAs != nil {
		n.RootCAs = c.RootCAs.Clone()
	}
	if c.ClientCAs != nil {
		n.ClientCAs = c.ClientCAs.Clone()
	}
	n.NextProtos = slices.Clone(c.NextProtos)
	n.CipherSuites = slices.Clone(c.CipherSuites)
	n.CurvePreferences = slices.Clone(c.CurvePreferences)
	n.EncryptedClientHelloConfigList = bytes.Clone(c.EncryptedClientHelloConfigList)
	n.Certificates = slices.Clone(c.Certificates)
	for i := range n.Certificates {
		n.Certificates[i] = cloneCertificate(n.Certificates[i])
	}
	if c.NameToCertificate != nil {
		n.NameToCertificate = make(map[string]*tls.Certificate, len(c.NameToCertificate))
		for key, cert := range c.NameToCertificate {
			if cert != nil {
				copy := cloneCertificate(*cert)
				n.NameToCertificate[key] = &copy
			} else {
				n.NameToCertificate[key] = nil
			}
		}
	}
	return n
}
