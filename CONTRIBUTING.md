# Contributing to agentlog

Thank you for your interest in contributing to **agentlog**!

## Prerequisites

- Go 1.22+ (see `go.mod`)

## Local Development

```bash
# Run static checks
go vet ./...

# Build all binaries and packages
go build ./...

# Run tests
go test -race ./...
```

## Submitting Changes

1. Fork the repository and create a branch from `main`.
2. Keep changes focused and include tests where appropriate.
3. Ensure `go vet ./...`, `go build ./...`, and `go test -race ./...` pass.
4. Open a pull request describing your change.

## License

By contributing, you agree that your contributions will be licensed under the [MIT License](LICENSE).
