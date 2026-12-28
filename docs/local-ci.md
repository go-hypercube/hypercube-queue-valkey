# Local CI compatibility checks

Run these commands from this repository:

```sh
python3 -m pip install -r scripts/requirements-ci.txt
make ci-check   # compile the Go tests using this repository's workflow revisions
make ci-test    # execute those Go tests; requires the workflow services locally
```

The checker is included here and does not need a sibling framework checkout.
It reads this repository's GitHub Actions workflows, snapshots your current files
into a temporary directory, and checks out companions at the revisions declared
by those workflows. Local sibling Git objects are only a cache; their current
branches never select dependency versions. Unpinned refs resolve remote HEAD.

Each job records commands.log and revisions.json. The temporary root also holds
summary.json. Failed jobs return a nonzero status. Default mode adds -run=^$ to
Go tests, compiling source, tests, and examples without running test bodies.
Package init functions still execute. Full mode runs the declared Go tests and
uses workflow environment values. It does not provision services or run lint,
JavaScript, browser tests, or arbitrary shell setup. Simple make test recipes
are supported; unsupported commands/expressions fail explicitly.

Install Git, Python 3.12+, and the Go version required by go.mod. Network access
to the companion repositories is required when commits are not cached. Checks
leave source branches and files untouched. Retained temporary workspaces and Go
caches can use significant disk; remove disposable artifacts after reviewing logs.

For one workflow job: python3 scripts/ci-local.py --repo . --job JOB_ID.
For all sibling Go repositories: python3 scripts/ci-local.py --repo . --all.
To reproduce an earlier pin: add --workflow /path/to/old-workflow.yml.

Before pushing cross-repository API changes, run make ci-check. A local make test
against development siblings alone does not validate the combination CI builds.
When a dependency API changed, update related workflow pins together and rerun.
Floating refs may change after a check; pin reviewed commits for reproducibility.
