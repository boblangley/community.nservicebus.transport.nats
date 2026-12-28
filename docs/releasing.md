# Releasing

[Intentional](https://github.com/wyrd-company/intentional-cli) manages the `nats-transport` release unit in `.intentional/config.yml` and `.intentional/release-model.json`. Its committed MSBuild projection is `src/Community.NServiceBus.Transport.Nats/Community.NServiceBus.Transport.Nats.csproj`. The test projects are excluded from the release inventory.

Install the CLI version used by CI as [Setting up](../CONTRIBUTING.md#setting-up) describes.

Automated releases run on the [Intentional Release](https://intentional.foo/docs/release/adopt/) standalone chain (`release-chain`, configured in `.toha.json` and `.github/intentional/plan.json`).

Existing bare SemVer tags (such as `2.0.0` and `2.0.1`) supply released-version authority. Keep this tag stream: do not add a `v` prefix or recreate an existing tag. Use a full checkout with tags when running Intentional locally.

## Record changes

Commit a Change Intent with each consumer-facing change:

```bash
intentional add --release-unit nats-transport:patch --message "Describe the change for users."
intentional status
intentional check
```

Use `patch` for fixes and compatible dependency updates, `minor` for new capabilities, and `major` for breaking changes. CI validates the configuration, intents, Release Model, and committed version against the release tags using the CLI pin recorded in `.github/actions/intentional/action.yml`. CI and documentation maintenance alone do not need an intent.

If you change `.intentional/config.yml` or add/remove projects, regenerate and commit the Release Model:

```bash
intentional model
intentional check
```

## Automated release flow

1. Merge changes with one or more pending intents into `main`.
2. After the `CI` workflow succeeds on `main`, `version.yml` applies the pending intents, commits the updated `.csproj` version and `src/Community.NServiceBus.Transport.Nats/CHANGELOG.md` directly to `main`, creates the bare SemVer tag, marks `intentional-release/in-flight`, and dispatches `release.yml` at the new tag.
3. `release.yml` claims the release, checks that the `publish-nuget` GitHub environment exists with required reviewers, and calls `build.yml` to verify the release, pack `Community.NServiceBus.Transport.Nats` (`.nupkg` and Portable PDB `.snupkg`), stage the files on a draft GitHub Release, and attest build provenance.
4. `smoke.yml` downloads the staged files, checks their SHA-256 digests, restores and builds an isolated consumer project against the staged `.nupkg` in Release configuration, and verifies each `.snupkg` contains Portable PDBs (`BSJB` header) whose paths match an assembly in the `.nupkg`.
5. `release.yml` pauses at the `Approve production` gate in the `publish-nuget` GitHub environment. Once a required reviewer approves the run (and approves the waiting `publish-nuget` publish job), `publish-nuget.yml` exchanges an OIDC token via `NuGet/login`, pushes `.nupkg` and `.snupkg` to NuGet.org, and waits until `v3-flatcontainer` serves the signed package with matching uncompressed entries.
6. `release.yml` publishes the GitHub Release notes and clears `intentional-release/in-flight`.

To retry a failed release, re-run only the failed jobs of the `Release` workflow run. To abandon a release before it publishes, first reject the waiting deployment or cancel the active `Release` run (because `release.yml` and `abandon.yml` share the `intentional-release` concurrency group without cancellation), then dispatch `abandon.yml` from `main` with its release tag.

## NuGet.org Trusted Publishing setup

`publish-nuget.yml` uses GitHub Actions OIDC through `NuGet/login` to obtain a short-lived NuGet API key immediately before publication. No stored `NUGET_API_KEY` secret is required.

The Trusted Publishing policy on nuget.org must match:

- Repository owner: `boblangley`
- Repository: `community.nservicebus.transport.nats`
- Workflow filename: `publish-nuget.yml` (NuGet.org verifies `job_workflow_ref`, so use `publish-nuget.yml` rather than `release.yml`)
- Environment: `publish-nuget`
- Package scope: allow pushing new versions of `Community.NServiceBus.Transport.Nats`

Remove or replace any remaining unscoped `release.yml` Trusted Publishing policy on nuget.org so unscoped workflow runs cannot publish. If nuget.org marks the new policy temporarily active, complete the first successful token exchange within seven days to make it permanent (or renew the policy on nuget.org and re-run failed jobs).

In GitHub repository settings:

- Create the `publish-nuget` environment under **Settings -> Environments**, add at least one required reviewer, uncheck **Allow administrators to bypass configured protection rules**, and allow version tags under deployment branches and tags.
- Set the GitHub Actions variable `NUGET_USER` (on the `publish-nuget` environment or at the repository level) to the NuGet.org profile username of the Trusted Publishing policy creator (`boblangley`).
- Set **Settings -> Actions -> General -> Artifact and log retention** to at least 30 days.
- Reserve the `intentional-release/` branch prefix if branch rulesets are enabled so GitHub Actions can create, force-push, and delete `intentional-release/in-flight`.
