module github.com/go-hypercube/hypercube-broadcast-redis

go 1.27.5

require (
	github.com/go-hypercube/hypercube-broadcast v0.2.2-0.20261230023429-cec2b39557d9
	github.com/redis/go-redis/v9 v9.21.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-hypercube/go-hypercube v0.0.0-20261230021522-fd51b11efdfc // indirect
	go.uber.org/atomic v1.11.0 // indirect
)

replace github.com/go-hypercube/hypercube-broadcast => ../hypercube-broadcast

replace github.com/go-hypercube/go-hypercube => ../go-hypercube
