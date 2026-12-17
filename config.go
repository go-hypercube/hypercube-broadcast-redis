package redis

import (
	"strconv"
	"strings"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// OptionsFromConfig reads explicit BROADCAST_* keys without environment lookup,
// dialing, backend selection, or TLS trust configuration. Redis DB permits zero.
func OptionsFromConfig(c config.Config) (Options, error) {
	shared, err := broadcast.FanoutOptionsFromConfig(c)
	o := Options{Fanout: shared}
	if err != nil {
		return o, err
	}
	addr, ok := c.Lookup("BROADCAST_REDIS_ADDR")
	if !ok {
		return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrMissingKey)
	}
	if strings.TrimSpace(addr) == "" {
		return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
	}
	o.ClientOptions.Addr = addr
	for _, item := range []struct {
		key    string
		target *string
	}{{"BROADCAST_REDIS_USERNAME", &o.ClientOptions.Username}, {"BROADCAST_REDIS_PASSWORD", &o.ClientOptions.Password}} {
		if raw, ok := c.Lookup(item.key); ok {
			if raw == "" {
				return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
			}
			*item.target = raw
		}
	}
	if raw, ok := c.Lookup("BROADCAST_REDIS_DB"); ok {
		n, err := strconv.ParseInt(raw, 10, strconv.IntSize)
		if err != nil || n < 0 {
			return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
		}
		o.ClientOptions.DB = int(n)
	}
	return o, nil
}
