.PHONY: test race lint fmt ci-check ci-test

# Test the codebase
test:
	@echo "Testing..."
	@go test ./...

# Test the codebase with race
race:
	@echo "Testing..."
	@go test -race -count=1 -timeout=5m ./...

lint:
	@echo "Running golangci-lint"
	@golangci-lint run ./...

# Format the codebase using golangci-lint fmt
fmt:
	@echo "Formatting using golangci-lint"
	@golangci-lint fmt ./...

# Check this repository using the dependency revisions declared by its CI.
ci-check:
	python3 scripts/ci-local.py --repo .

# Check this repository using the dependency revisions declared by its CI.
ci-test:
	python3 scripts/ci-local.py --repo . --full
