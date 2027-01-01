# General Agent Manager

This repository contains the **v0.0 development harness** for a planned local-first
agent manager. Phase 0 covers requirements, review gates, offline checks, and a
container smoke test. Product development has not started. There is no runtime,
client, or deployable service.

## Check a checkout

Run these commands from the repository root with Python 3.11 or newer.
Use your installed interpreter name in place of `python3.12` if needed.

```sh
python3.12 -I -B harness/scripts/validate.py
python3.12 -I -B -m unittest discover -s harness/scripts -v
```

The commands use the standard library and need no network, credentials, model
calls, or package installation. The [validator guide](harness/scripts/README.md)
describes their coverage and failure behavior.

## Container smoke test

On a Docker host, build the image and run the same validator. The first build
needs access to the public base image unless it is cached.

```sh
docker build --network=none --tag gam-harness:local .
docker run --rm --network=none --read-only --cap-drop=ALL --security-opt=no-new-privileges gam-harness:local
```

[CI](.github/workflows/ci.yml) declares the Python 3.11–3.14 checks and a
separate image smoke test for pushes and pull requests. It has no publication
or deployment step.

## Review the baseline

- [Harness index](harness/index.md) and [baseline report](harness/baseline/report.md)
- [47 original criteria](harness/specs/acceptance.csv) and [35 mandatory additions](harness/specs/acceptance-fd.csv)
- [Decision crosswalk](harness/specs/decisions/0005-v00-freeze.md) and [10 harness gates](harness/gates/README.md)
- [Evidence rules](harness/evidence/README.md) and [promotion plan](harness/policies/git.toml)

All 82 product criteria and 10 harness gates remain `not_run`.
Static checks cannot authorize execution or certify a product.

## License

Original material uses the source-available [MIT + No Capture License 1.1](LICENSE)
(`LicenseRef-MITNC-1.1`). See [provenance and third-party notices](THIRD_PARTY_NOTICES.md)
for the license template and the Orca research reference.

## Preferred General Manager (planned)
OpenAI Dot will use the ordinary local GAM CLI on an authorized connected
computer. A qualified backup may assume the same role. See
[decision 0002](harness/specs/decisions/0002-dot-manager.md).
Phase 0 does not implement or activate either manager.

## P0: quality, security, and authorization
These are prerequisites to every product change, not late-stage features.
See [decision 0003](harness/specs/decisions/0003-p0-quality-security.md)
and the [quality and security plan](harness/specs/quality-security.md).
The current repository remains specification and offline-validation only.

The [runtime safety decision](harness/specs/decisions/0004-runtime-safety.md)
requires a verified offline admission and isolation gate before the first real
agent run; later analytics cannot substitute for admission checks.
