# Contributing to Community.NServiceBus.Transport.Nats

## Reporting an issue

Search the [existing issues](https://github.com/boblangley/community.nservicebus.transport.nats/issues), then open a new one. For a bug, include the steps to reproduce it, the NATS server version, the .NET version, and any error messages and stack traces.

## Setting up

Open the repository in its dev container, which brings the .NET SDK, a NATS server with JetStream, and the tools the tasks use.

Without the dev container, install the .NET SDK that [global.json](global.json) names, the .NET 10 runtime for the test projects, Docker, [Intentional](https://github.com/wyrd-company/intentional-cli), and the command-line tools in [.config/requirements-tools.txt](.config/requirements-tools.txt):

```sh
npm install --global @wyrd-company/intentional@0.6.8
python3 -m venv .venv
.venv/bin/pip install --require-hashes -r .config/requirements-tools.txt
source .venv/bin/activate
```

Activate `.venv` (`source .venv/bin/activate`) in any new shell before running `task`. The installed git hooks automatically prepend `.venv/bin` to `PATH`.

Then install the git hooks:

```sh
lefthook install
```

## Making a change

1. Fork the repository and branch from `main`.
2. Write commits as [Conventional Commits](https://www.conventionalcommits.org), such as `fix(receiving): acknowledge after the handler completes`.
3. Add tests for new behaviour and update the documentation it changes.
4. For a change that affects package consumers, add an Intentional change intent and commit the file it writes to `.intentional/intents/`:

```sh
intentional add --release-unit nats-transport:patch --message "Describe the fix for users."
```

Use `minor` for a new capability and `major` for a breaking change. Documentation and CI changes need no intent. Leave the package version and changelog to the [release procedure](docs/releasing.md).

After changing a package reference, run `task lock` and commit the updated `packages.lock.json` files.

Open a pull request against `main` that says what changed and why. It is reviewed before it is merged, and CI must pass.

## Checking a change

`task check` runs what a pull request must pass. The integration tests need the NATS server that `task nats:up` starts; the dev container already runs one.

```sh
task nats:up
task check
```

`task test:unit` runs the tests that need no server. To run one test:

```sh
dotnet test src/Community.NServiceBus.Transport.Nats.Tests --filter Name=Approve
```

`task audit` checks for known-vulnerable packages. CI runs it when dependencies change and once a week.

[docs/architecture.md](docs/architecture.md) describes how the transport is built.
