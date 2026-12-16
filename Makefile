SHELL := /bin/bash
NS ?= hl-ses

.PHONY: build test test-race run-local docker-build deploy loadtest logs clean

build:
	go build -trimpath -ldflags="-s -w -X main.version=1.0.0" -o bin/server ./cmd/server

test:
	go test ./...

test-race:
	go test -race ./...

run-local:
	PORT=8080 REDIS_ADDR=127.0.0.1:6379 PPROF_ADDR=:6060 go run ./cmd/server

docker-build:
	eval "$$(minikube docker-env)" && docker build -t hl-ses-go:1.0 .

deploy:
	./scripts/deploy.sh

loadtest:
	./scripts/run-locust-job.sh

logs:
	kubectl logs -f deployment/hl-ses-go -n $(NS)

clean:
	rm -rf bin
