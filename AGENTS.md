## Project Overview

This repository belongs to Go Hypercube, a batteries-included Go backend framework.
The ecosystem is in active development and has no current users; backward
compatibility is not required.

## Maintaining this guide

The canonical project-wide guide is maintained in the `go-hypercube` repository.
Every repository must contain its own complete copy. Copy project-wide policy
updates into each repository and keep these files self-contained.

## Coding Style & Patterns

Apply Go-specific rules to Go code. Use the repository's native tooling for
other languages, scripts and assets.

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
- Document every function, struct and its fields, interface and its methods,
  and global variable.

## Testing

- Add a regression test for bug fixes.
- Test new behavior and meaningful edge cases.
- Reuse existing test patterns and helpers.
- Keep tests deterministic; avoid sleeps for synchronization.
- Run appropriate repository tests after code changes; Go modules use `make test`.
- For Go concurrency changes, run `go test -race ./...`.

## Verification & Build Commands

For Go modules with these Makefile targets:

- Format code: `make fmt`
- Run unit tests: `make test`
- Lint code: `make lint`
- After dependency changes: `go mod tidy`
- Run checks appropriate to the change.

## Git

- Never commit directly to `main` or push changes directly to `main`.
- Before making changes in a Git repository, check the current branch and working
  tree. If you are on `main` or a detached HEAD, create and switch to a new branch.
  Reuse an existing branch only when it is intended for the current task.
- Use descriptive branch names, such as `feat/request-validation`,
  `fix/queue-shutdown`, or `docs/git-guidelines`.
- Preserve existing uncommitted work. Never discard or overwrite unrelated
  changes, rewrite shared history, or force-push without explicit authorization.
- Never commit secrets, credentials, or local environment files containing
  sensitive values.
- Write clear Conventional-Commits messages describing the change and its purpose.
- When finished prepare the branch for the PR.

<!-- CODEGRAPH_START -->

## CodeGraph

In repositories indexed by CodeGraph (a `.codegraph/` directory exists at the repo root), reach for it BEFORE grep/find or reading files when you need to understand or locate code:

- **MCP tool** (when available): `codegraph_explore` answers most code questions in one call — the relevant symbols' verbatim source plus the call paths between them, including dynamic-dispatch hops grep can't follow. Name a file or symbol in the query to read its current line-numbered source. If it's listed but deferred, load it by name via tool search.
- **Shell** (always works): `codegraph explore "<symbol names or question>"` prints the same output.

If there is no `.codegraph/` directory, skip CodeGraph entirely — indexing is the user's decision.
<!-- CODEGRAPH_END -->

## Ecosystem integration

For features and changes to public APIs, defaults, configuration, persistence or
lifecycle behavior, review ecosystem impact before implementation and again before
handoff. Completing the implementation in one package is not sufficient when
other surfaces expose or depend on that behavior. Update affected surfaces; leave
unaffected surfaces alone and record why they need no changes.

Repository names below identify companion projects, not assumed filesystem paths.
Locate actual affected repositories before assuming they are unaffected, and
respect each repository's own instructions when changing it.

| Surface | Required impact review |
| --- | --- |
| Core and execution scopes | Public interfaces, optional capabilities, defaults, validation, sentinel errors, namespace isolation, and application/plugin/job entrypoints. Keep SQL-free and disabled-feature configurations working. |
| Inspect | Typed events, adapters, categories/filters, stage history, error visibility, and message/activity correlation. Keep the dashboard read-only and observe confirmed transitions only. |
| Observe and telemetry | Core observe hooks, propagation, operation/stage/error vocabularies, and hypercube-otel spans, counters, durations, gauges and owned callback cleanup. Bound metric labels; IDs and error text must not become labels. |
| Logging and diagnostics | Use the existing contextual logger with stable identifiers and safe reason codes. Redact payloads, credentials, ciphertext and collaborator panic/error text where sensitive; avoid duplicate failure logs. |
| Console and CLI | Core console commands plus cli launcher allowlists/help, generated bootstrap, typed config, validation, environment examples, Makefile targets and explicit infrastructure migrations. Keep administrative reads separate from worker/Boot side effects. |
| Plugins and drivers | Review affected hypercube-* implementations, wrappers and shared contract helpers. Interface changes must be exercised against implementations; optional capabilities must not become mandatory accidentally. |
| HTTP and API contracts | When applicable, update route/request/response behavior, validation, authorization, schemas and hypercube-openapi generation/tests. |
| Documentation and examples | Update affected README files, GoDoc, compiling examples, command/configuration references and operational instructions. Examples must use the actual supported API and dependency combination. |
| Dependencies, CI and releases | Review go.mod/go.sum, CLI driver catalogs, checked-out companion revisions and workflow pins. Coordinate dependent changes and document their merge/publish order. |

### Behavioral and operational contracts

- Describe guarantees precisely. An insertion into an uncommitted transaction is
  not a commit; queue acceptance is not handler success; ambiguous outcomes may
  require idempotency and duplicate recovery. Events and docs must agree.
- Review context/deadline propagation, concurrency bounds, ownership, cancellation
  and shutdown order. Isolate observation failures from business behavior; custom
  callbacks must have a documented prompt-return/cooperative-cancellation contract.
- Keep optional features opt-in. Validate required dependencies and persistent
  secrets explicitly; never generate replacement encryption keys during startup.
  Cover key rotation and recovery when encrypted retained data is affected.
- Review migrations, transactional storage requirements, supported SQL dialects,
  retry/lease recovery, cleanup and retention. Schema creation and destructive
  operations must remain explicit; never reset application data automatically.
- On affected hot paths, review queries/indexes, batching, memory and input bounds,
  contention and storage growth; avoid introducing unbounded resource use.

### Integration verification and handoff

- Test runtime behavior at the changed boundary, not only compilation: include
  applicable disabled/default configurations, namespace isolation, negative paths,
  cancellation, recovery, duplicate/uncertain outcomes and diagnostic redaction.
- Test generated projects when bootstrap, commands, configuration or public APIs
  change. Run the affected adapter matrix and a real generated runtime workflow.
  Set HYPERCUBE_FRAMEWORK_DIR to the exact framework checkout for CLI integration;
  an unset variable skips that suite and does not verify generated applications.
- During development, verify the exact intended checkout combination. Before
  release, also verify the published/pinned dependencies consumers and CI resolve.
  Local replace directives alone do not prove release readiness. For unreleased
  changes, record publication checks as pending release steps; do not label
  unpushed commits as published or claim remote CI passed based on local checks.
- Keep unit/race checks and expensive generated/live integration suites explicit.
  Give integration suites suitable bounded budgets; investigate a timeout before
  changing it. Never disable a check, checksum verification or a service suite to
  manufacture a passing result. Use writable temporary caches when needed.
- Verify service readiness and run relevant integration suites with their required
  settings. Treat container IDs in local notes as temporary; discover actual
  running services. Missing services or skipped suites must be reported.
- In the PR/handoff, give a brief disposition for affected surfaces: changed,
  checked and unchanged (with a reason), or blocked (with the missing repo/access
  or prerequisite). List repositories/branches and exact tested revisions when
  coordinating repositories, commands/results, documentation updates and remaining
  release steps. Complete available authorized work before reporting a blocker.

### Documentation website status

A separate documentation website/repository is not implemented yet and is deferred.
Use repository READMEs, GoDoc and examples now; do not create or deploy a website
as a side effect of feature work. Once a documentation repository exists, record
its real location here and include its pages, navigation, examples and applicable
build/link checks in the impact review. Website absence alone is not a blocker.

## Required checks before handoff

Run applicable checks from this repository's root (the directory containing
`go.mod` for a Go module), not from a parent directory containing other projects.
Use only commands supported by this repository; use native checks for shell,
assets or other non-Go work.

- **Go source or tests:** run `make fmt`, `make test` and `make lint`.
- **Concurrency or lifecycle:** also run
  `go test -race -count=1 -timeout=5m ./...`.
- **Integration behavior:** run relevant runtime suites with their required service
  settings. Compilation alone does not establish runtime correctness.
- **Dependencies:** run `go mod tidy`, review module/checksum changes and rerun
  affected tests for Go module changes. For generated dependency catalogs, test
  the generated projects against the final selected versions.
- **Documentation only:** review the diff and run `git diff --check`. Go suites
  need not be repeated unless executable commands or configuration changed.

Verification and reporting rules:

- Run checks after the final relevant edit and inspect their exit status/output.
  Do not repeat expensive suites for prose-only edits after successful checks.
- Reproduce failures against the actual failing revision and dependency
  combination, then verify the fix against the final intended combination. A
  passing test of unrelated code or dependencies is not evidence of a fix.
- Record completed commands/results and failed or skipped checks. When
  investigating CI, include the tested revisions, dependency pins and log paths.
- If a required tool, service, disk budget or network access is unavailable,
  identify what remains unverified and complete other available work.
- Do not commit or create a PR with an unresolved required check failure unless
  the user explicitly authorizes that exception. Preserve changes and report the
  blocker instead of claiming success.

## SQL identity conventions

Apply these rules when working on persistent framework or example SQL tables:

- Use generated signed 64-bit `id` primary keys. Keep dialect DDL helpers private
  to the repository that owns them.
- Preserve public IDs and former composite keys with unique constraints. Omit
  generated IDs on insert and retain existing numeric IDs on upsert.
- Use numeric foreign keys for local records and translate public IDs at API
  boundaries. Keep external authorization subjects and notification recipients
  as strings.
- Parser-only SQL fixtures are exempt from these identity conventions.
- Initial-schema changes require an explicit development database reset. Never
  automatically erase application data.
