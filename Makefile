.RECIPEPREFIX = >
COMPOSE := docker compose -f test/e2e/testdata/docker-compose.yaml

.PHONY: build test lint e2e-etcd e2e-postgres e2e-down

build:
> go build -o bin/apisix-config-store ./cmd/apisix-config-store

test:
> go test ./...

lint:
> go vet ./...
> go vet -tags=e2e ./test/e2e/...

e2e-etcd: e2e-down
> STORE_ADDR=etcd:2379 $(COMPOSE) --profile etcd up -d --build --wait
> STORE_ADDR=etcd:2379 BACKEND=etcd go test -tags=e2e -count=1 -v ./test/e2e/...

e2e-postgres: e2e-down
> STORE_ADDR=config-store:2379 $(COMPOSE) --profile postgres up -d --build --wait
> STORE_ADDR=config-store:2379 BACKEND=postgres go test -tags=e2e -count=1 -v ./test/e2e/...

e2e-down:
> STORE_ADDR=x $(COMPOSE) --profile etcd --profile postgres down -v --remove-orphans
