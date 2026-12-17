package redis

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/redis/go-redis/v9"
)

func TestConstructorNoDialAndSnapshot(t *testing.T) {
	called := false
	roots := x509.NewCertPool()
	cert := tls.Certificate{Certificate: [][]byte{{1, 2, 3}}}
	native := sdk.Options{Addr: "127.0.0.1:1", TLSConfig: &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}, NextProtos: []string{"one"}}, Dialer: func(context.Context, string, string) (net.Conn, error) { called = true; return nil, errors.New("dial") }}
	f, err := New(Options{Fanout: broadcast.FanoutOptions{Namespace: "test"}, ClientOptions: native})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	native.TLSConfig.NextProtos[0] = "mutated"
	native.TLSConfig.Certificates[0].Certificate[0][0] = 9
	if called {
		t.Fatal("constructor dialed")
	}
	if f.options.ClientOptions.TLSConfig.NextProtos[0] != "one" || f.options.ClientOptions.TLSConfig.Certificates[0].Certificate[0][0] != 1 || f.options.ClientOptions.TLSConfig.RootCAs == roots {
		t.Fatal("mutable TLS state borrowed")
	}
}

func TestInvalidOptions(t *testing.T) {
	for _, o := range []Options{{}, {Fanout: broadcast.FanoutOptions{Namespace: "test"}}, {Fanout: broadcast.FanoutOptions{Namespace: "test"}, ClientOptions: sdk.Options{Addr: "localhost:1", DB: -1}}, {Fanout: broadcast.FanoutOptions{Namespace: "test"}, ClientOptions: sdk.Options{Addr: "localhost:1", TLSConfig: &tls.Config{InsecureSkipVerify: true}}}} {
		if _, err := New(o); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
}
