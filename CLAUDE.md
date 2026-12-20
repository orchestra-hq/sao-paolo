# Agent notes

See [CONTRIBUTING.md](CONTRIBUTING.md) for general development and CI.

Adding a state backend (somewhere new to keep dbt state)? Follow
[docs/state-backends.md](docs/state-backends.md).

## Cutting a release

Releases use [release-please](https://github.com/googleapis/release-please). The workflow
(`.github/workflows/release-please.yml`) only runs on manual dispatch. Never create tags,
GitHub Releases, or version bumps by hand.

1. **Check there is something to release.** Only `feat:` (minor), `fix:` (patch), `perf:`
   and `revert:` commits since the last tag produce a release.
   ```bash
   git log "$(git describe --tags --abbrev=0 origin/main)"..origin/main --oneline
   ```
2. **Open or update the release PR** by dispatching the workflow on `main`:
   ```bash
   gh api -X POST repos/orchestra-hq/sao-paolo/actions/workflows/release-please.yml/dispatches -f ref=main
   ```
   This opens `chore(main): release X.Y.Z` from branch `release-please--branches--main`.
   A second job (`sync-uv-version`) then commits the `pyproject.toml` / `uv.lock` bump to
   that PR. Wait for both before reviewing.
3. **A human reviews and merges the release PR.** Agents must not merge it.
4. **Dispatch the workflow again after the merge.** This run creates the tag (no `v` prefix,
   e.g. `1.6.1`) and the GitHub Release. Publishing the release triggers
   `.github/workflows/publish-pypi.yml`, which uploads to PyPI.

### Gotchas

- **`Validation Failed: ... "already_exists","field":"tag_name"`**: a previous release PR
  was still labelled `autorelease: pending` even though its tag already exists (usually the
  release was created by hand). The failing run relabels that PR `autorelease: tagged`, so
  just dispatch the workflow again.
- Each dispatch regenerates the release PR branch, so any extra commits pushed to it are
  dropped. Put other changes in a normal PR.
- Don't hand-edit `CHANGELOG.md` or the version in `pyproject.toml` / `uv.lock`. To fix
  changelog lines, use `BEGIN_COMMIT_OVERRIDE` / `END_COMMIT_OVERRIDE` in a merged PR body
  (see CONTRIBUTING.md).
