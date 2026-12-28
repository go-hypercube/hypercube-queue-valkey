## Project Overview

A batteries-included Go backend framework.

WE ARE IN DEV stage and there is no current users we do not have to backward compatibility anything

## Coding Style & Patterns

- Follow existing code patterns and keep changes focused.
- Format Go code with `make fmt`.
- Use `any` instead of `interface{}`.
- Give every goroutine a clear owner and shutdown mechanism. Propagate
  `context.Context` for cancellable work and set timeouts where operations
  could otherwise wait indefinitely.
- Prefer sentinel errors declared with `var ErrX = errors.New("...")` when
  callers need to distinguish failures; check them with `errors.Is`.
- Use struct error types only when callers need additional error data or
  behavior; inspect them with `errors.As`.
- Wrap external errors with useful context using `fmt.Errorf("context: %w", err)`
  when preserving the underlying error helps callers.
- Document every function, struct (with its fields), interface (with its functions), global vars.

## Testing

- Add a regression test for bug fixes.
- Test new behavior and meaningful edge cases.
- Reuse existing test patterns and helpers.
- Keep tests deterministic; avoid sleeps for synchronization.
- Run `make test` after code changes.
- Run `go test -race ./...` when changing concurrency.

## Verification & Build Commands

- Format code: `make fmt`
- Run unit tests: `make test`
- Lint code: `make lint`
- After dependency changes: `go mod tidy`
- Run checks appropriate to the change.

<!-- CODEGRAPH_START -->

## CodeGraph

In repositories indexed by CodeGraph (a `.codegraph/` directory exists at the repo root), reach for it BEFORE grep/find or reading files when you need to understand or locate code:

- **MCP tool** (when available): `codegraph_explore` answers most code questions in one call — the relevant symbols' verbatim source plus the call paths between them, including dynamic-dispatch hops grep can't follow. Name a file or symbol in the query to read its current line-numbered source. If it's listed but deferred, load it by name via tool search.
- **Shell** (always works): `codegraph explore "<symbol names or question>"` prints the same output.

If there is no `.codegraph/` directory, skip CodeGraph entirely — indexing is the user's decision.
<!-- CODEGRAPH_END -->

## Required checks before handoff

Before committing, creating or updating a PR, or reporting work complete, run
checks appropriate to the final changes and inspect their exit status/output:

- Go source or test changes: run `make fmt`, `make test`, and `make lint`.
- Concurrency or lifecycle changes: also run `go test -race -count=1 -timeout=5m ./...`.
- Go API, dependency, example, build, or CI-workflow changes: run `make ci-check`
  from the affected repository. This compiles tests against the companion
  revisions declared by its workflows. A passing test against current sibling
  branches is not a substitute. For changes across repositories, run the check
  in every affected repository, or use the checker's `--all` mode.
- Integration behavior changes: run `make ci-test` with the required local
  services available, or run the relevant integration suites with their required
  environment settings. Compile-only checks do not establish runtime correctness.
- Dependency changes: run `go mod tidy`, review module/checksum changes, then
  rerun the relevant tests and CI compatibility check.
- Documentation-only changes: review the diff and run `git diff --check`;
  Go suites need not be repeated unless executable commands/configuration changed.

See the affected repository's `docs/local-ci.md` for checker prerequisites and limitations. From the
workspace root, use the affected repository's path for commands; the workspace
root itself is not a Go module.

Run checks after the final relevant edit. Do not repeat expensive suites for
prose-only edits after successful verification. Never describe a failure as fixed
based solely on testing a different revision or dependency combination. Record
which checks ran, any failed/skipped checks, and the exact revisions/logs when
investigating CI. If a required tool, service, disk budget, or network access is
unavailable, state what remains unverified. Do not commit or create a PR with an
unresolved required check failure unless the user explicitly authorizes that
exception; preserve the changes and report the blocker instead of claiming success.
