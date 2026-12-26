module github.com/go-hypercube/hypercube-broadcast-memory

go 1.27.3

require (
	github.com/coder/websocket v1.8.16
	github.com/go-hypercube/hypercube-broadcast v0.0.0
)

require github.com/go-hypercube/go-hypercube v0.0.0 // indirect

replace github.com/go-hypercube/hypercube-broadcast => ../hypercube-broadcast

replace github.com/go-hypercube/go-hypercube => ../go-hypercube
