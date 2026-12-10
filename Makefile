.PHONY: check check-go check-web run

check: check-go check-web

check-go:
	go test ./...
	go vet ./...

check-web:
	cd web && npm ci --ignore-scripts && npm run check && npm run build

run:
	go run ./cmd/homemonitor
