.PHONY: up down run-worker run-api test clean

up:
	docker compose up -d

down:
	docker compose down

run-worker:
	go run ./worker

run-api:
	go run ./api

test:
	go test ./... -v

clean:
	rm -f *.out *.test
