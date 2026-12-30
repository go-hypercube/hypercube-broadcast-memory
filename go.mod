module github.com/go-hypercube/hypercube-broadcast-memory

go 1.27.3

require (
	github.com/coder/websocket v1.8.16
	github.com/go-hypercube/hypercube-broadcast v0.2.2-0.20261230023429-cec2b39557d9
)

require github.com/go-hypercube/go-hypercube v0.0.0-20261230021522-fd51b11efdfc // indirect

replace github.com/go-hypercube/hypercube-broadcast => ../hypercube-broadcast

replace github.com/go-hypercube/go-hypercube => ../go-hypercube
