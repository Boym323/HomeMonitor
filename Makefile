.PHONY: check check-go check-web check-python run

check: check-go check-web check-python

check-go:
	go test ./...
	go vet ./...

check-web:
	cd web && npm ci --ignore-scripts && npm run check && npm test && npm exec -- playwright install chromium && npm run test:e2e && npm run build

check-python:
	python3 -m unittest discover -s scripts -p 'test_*.py'

run:
	go run ./cmd/homemonitor
