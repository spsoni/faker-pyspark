# AGENTS.md — faker-pyspark

How to work here: `CLAUDE.md`. Status: `docs/compass/STATUS.md`. This file holds lessons
and decisions taken without the owner, so they can be checked and undone.

## Lessons

- **Dependency bumps must not raise the runtime floor.** This is a published library:
  `faker>=18.11` is the range users can install, and CI's `test-minimum` job proves it.
  Dependabot once rewrote it to `faker>=40.69.0` in a "chore" bump (PR #19). The uv
  entry in `.github/dependabot.yml` now uses `versioning-strategy: increase-if-necessary`.
  Check `pyproject.toml` `dependencies` in every dependency PR.
- **Faker updates can change seeded values of Faker's own methods** (for example
  `binary()`, `timezone()`, locale IDs). Our generation uses `faker.random` and a
  per-row `seed_instance`, so faker-pyspark's own seeded output is unaffected. Read the
  Faker changelog anyway.

## Decisions taken at night (owner asleep)

- 2026-12-20: merged dependency PRs #20 (actions), #18 (dev deps) and #19 (faker
  40.69.0, lock-only), each after hub VERIFIED and green CI. Deleted the superseded
  branches `dependabot/github_actions/actions/setup-java-6` and
  `.../upload-artifact-7`. Left `story-004-scale` and release PR #11 alone (see STATUS).
  Undo: revert the squash commits on `main`.
