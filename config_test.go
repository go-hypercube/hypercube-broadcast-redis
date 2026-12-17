package redis

import (
	"errors"
	"strings"
	"testing"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// settings is an explicit snapshot, never an environment reader.
type settings map[string]string

func (s settings) Lookup(k string) (string, bool)  { v, ok := s[k]; return v, ok }
func (s settings) ReadString(k string) string      { return s[k] }
func (settings) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (settings) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }
func TestRedisConfiguration(t *testing.T) {
	for _, db := range []string{"0", "4"} {
		o, err := OptionsFromConfig(settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_REDIS_ADDR": "127.0.0.1:16379", "BROADCAST_REDIS_DB": db, "BROADCAST_REDIS_USERNAME": "user", "BROADCAST_REDIS_PASSWORD": "secret"})
		if err != nil || o.ClientOptions.Addr != "127.0.0.1:16379" || o.ClientOptions.Username != "user" || o.ClientOptions.Password != "secret" {
			t.Fatal("configuration lost", err)
		}
	}
	for _, c := range []config.Config{nil, settings(nil), settings{"BROADCAST_NAMESPACE": "test"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_REDIS_ADDR": ""}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_REDIS_ADDR": "localhost:1", "BROADCAST_REDIS_DB": "-1"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_REDIS_ADDR": "localhost:1", "BROADCAST_REDIS_DB": ""}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_REDIS_ADDR": "localhost:1", "BROADCAST_REDIS_DB": "99999999999999999999999999999"}} {
		if _, err := OptionsFromConfig(c); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		} else if strings.Contains(err.Error(), "999999") {
			t.Fatal("unsafe configuration error")
		}
	}
}
