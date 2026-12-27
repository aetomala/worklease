# Contributing to worklease

Thank you for your interest in contributing. This document covers how to report bugs, propose
changes, and submit pull requests.

---

## Code of conduct

This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md). By participating you agree to
uphold it.

---

## Reporting bugs

Open a GitHub issue with the bug report form. Do not report a security vulnerability in an issue;
follow [SECURITY.md](SECURITY.md) instead. Include:

- Go version (`go version`)
- worklease version or commit SHA
- A minimal reproduction — the smallest code that triggers the bug
- What you expected to happen and what actually happened

---

## Proposing changes

For non-trivial changes, open an issue before writing code. This lets us discuss whether the
change fits the library's scope and how it should be designed before you invest time implementing
it.

For minor fixes (documentation, typos, obvious bugs), a pull request without a prior issue is
fine.

---

## Design decisions and ADRs

`worklease` maintains an [Architecture Decision Record](docs/adr/) for every significant design
choice. If your change involves a new design decision — a new API, a change to backend
semantics, a new option type — include an ADR in your pull request.

ADRs live in `docs/adr/` and follow the format of the existing files. Use the next available
number and a short slug: `NNNN-short-description.md`.

---

## Development setup

```bash
git clone https://github.com/aetomala/worklease
cd worklease
go build ./...
go test -race ./...
```

The PostgreSQL integration tests require a running PostgreSQL instance. Set `WORKLEASE_TEST_POSTGRES_DSN`
to a valid DSN before running them:

```bash
WORKLEASE_TEST_POSTGRES_DSN="postgres://user:pass@localhost/worklease_test?sslmode=disable" \
    go test -race -tags integration ./backend/postgres/...
```

The user in the DSN must be able to create tables and roles, because one spec runs every method as a role with only the documented permissions. A superuser can do both, and so can a user with `CREATEROLE` that owns the database.

The same variable, `WORKLEASE_TEST_POSTGRES_DSN`, also runs the `integration/` suite against PostgreSQL, in its own schema `worklease_integration`: `go test ./integration/...`. With `WORKLEASE_REQUIRE_POSTGRES` set, a missing DSN fails that suite too instead of skipping its PostgreSQL specs.

Both suites open `github.com/lib/pq` by default. Set `WORKLEASE_TEST_POSTGRES_DRIVER=pgx` to run them on `github.com/jackc/pgx/v5/stdlib` instead (`make test-pgx` does this, and `make ci` includes it); any value other than `postgres` or `pgx` fails the suite. CI runs both drivers.

The etcd tests require a running etcd. Start one node and set `WORKLEASE_TEST_ETCD_ENDPOINTS`:

```bash
docker run -d --name worklease-etcd -p 2379:2379 \
    -e ETCD_LISTEN_CLIENT_URLS=http://0.0.0.0:2379 \
    -e ETCD_ADVERTISE_CLIENT_URLS=http://127.0.0.1:2379 \
    quay.io/coreos/etcd:v3.7.5
WORKLEASE_TEST_ETCD_ENDPOINTS=http://localhost:2379 go test -race ./backend/etcd/... ./integration/...
```

The same variable runs both the `backend/etcd` suite and the etcd specs of the `integration/` suite. With `WORKLEASE_REQUIRE_ETCD` set, missing endpoints fail those specs instead of skipping them.

One more spec in `backend/etcd` starts its own three-node cluster on local ports and kills its leader. It takes about 50 seconds and runs only when `WORKLEASE_TEST_ETCD_BIN` is also set, to the absolute path of an `etcd` binary for your platform, for example from an [etcd release](https://github.com/etcd-io/etcd/releases). CI runs it on every supported etcd version.

---

## Pull request guidelines

- **One logical change per PR.** Keep pull requests focused — a bug fix is a bug fix, not a
  bug fix plus a refactor plus a new feature.
- **Tests required.** New behavior must have tests. Bug fixes should include a test that would
  have caught the bug.
- **Table-driven tests.** Unit tests use table-driven format with named cases. Test names are
  sentences describing the scenario, not identifiers.
- **Pass CI.** All checks must pass before review. Run `make ci` locally first.
- **Update CHANGELOG.md.** Add a line under `[Unreleased]` describing the change.

---

## Branch naming

```
feat/short-description
fix/short-description
chore/short-description
docs/short-description
```

---

## Code style

- All exported identifiers have godoc-format comments starting with the identifier name.
- `doc.go` at the package root states the package's single responsibility.
- Why comments only — inline comments explain intent, not what the code does.
- Errors returned from library functions are wrapped with `fmt.Errorf` including enough context
  to identify the operation without a stack trace.
- No abbreviations in exported names: `workID` not `wid`, `holderID` not `hid`.

---

## License

By contributing, you agree that your contributions will be licensed under the
[Apache 2.0 License](LICENSE).
