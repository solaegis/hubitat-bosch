## Learned User Preferences

- Prefer pushing reviewed work directly to `main` without opening a PR (`ce-commit-push-main` workflow).
- Git commits for this repo should use the `solaegis` identity, not the personal global Git user; set repo-local `user.name` / `user.email` if needed.

## Learned Workspace Facts

- Hubitat drivers: `bosch.groovy` (fridge) and `bosch-dishwasher.groovy` (dishwasher). HPM manifest in `packageManifest.json`; setup docs in `README.md` and `README-dishwasher.md`; OAuth debug helper `bosch-probe.sh`.
- Fridge and dishwasher Hubitat devices must use separate Home Connect Device Flow Client IDs. Pairing a second device on the fridge Client ID can revoke the fridge refresh token.
- Hubitat namespace is `solaegis` in driver metadata. Unrelated to Git commit author.
- Hubitat Groovy sandbox forbids cross-references between `@Field static` fields inside static initializers; use string literals in `KEY_MAP` and lazy-build derived maps (e.g. `attrToKeyMap()`).
- Hubitat driver methods belong after the `metadata {}` block, not between `@Field` declarations and metadata.
- Hubitat has no `Configure` capability; discovery is exposed via `command "configure"` calling `configure()`.
- Home Connect OAuth apps must register with **Device Flow** at developer.home-connect.com (not the API Web Client app).
- Some appliances report legacy aggregate door key `BSH.Common.Status.DoorState` (not only per-compartment door keys); `Locked` maps to closed.
- Mode attributes (eco, vacation, super, child lock) intentionally omit Switch capability; dashboard toggles use virtual switches + Rule Machine.
- Driver self-imposes ~800 API requests/day under Home Connect's 1000/day hard limit.
- Versioning: `bosch.groovy` `version()` returns `vX.Y.Z`; `packageManifest.json` uses `X.Y.Z`; release tags use `vX.Y.Z`.
- GitHub repo: `solaegis/hubitat-bosch`; default branch `main`.
