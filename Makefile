SHELL := /bin/bash
.PHONY: test up monitor bench cache status down
test:
	go vet ./...
	go test -race -v ./...
up:
	bash scripts/up.sh
monitor:
	bash scripts/monitor.sh
cache:
	bash scripts/cache.sh
bench:
	mkdir -p .run
	go build -o .run/load ./cmd/load
	source scripts/context.sh && bash scripts/$@.sh
status:
	source scripts/context.sh && kubectl -n pulse get pods,hpa,ingress
down:
	KUBECONFIG="$(CURDIR)/.run/kubeconfig" kind delete cluster --name pulse-lab
