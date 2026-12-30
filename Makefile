.PHONY: test race lint fmt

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
