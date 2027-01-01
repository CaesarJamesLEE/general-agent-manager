# Offline validation

Run from the repository root. To reproduce the full local matrix, use the
four installed interpreters. Each command also runs independently.

```sh
for python in python3.11 python3.12 python3.13 python3.14
do
  "$python" -I -B harness/scripts/validate.py || exit 1
  "$python" -I -B -m unittest discover -s harness/scripts -v || exit 1
done
```

The entry point resolves its own repository root. It reads the required file
inventory, checks relative Markdown links, parses TOML and CSV, verifies
revision and policy constraints, and validates the workflow graphs, gate
references, acceptance IDs, and synthetic event and handoff. It checks the
frozen registers against their SHA-256 values in [configuration](../harness.toml).
Both product matrices share unique case names. Check the FD crosswalk,
original links, independent owners, M2a before M2b and all `not_run` statuses.
The baseline revision belongs to the original registers. The current revision
covers the combined requirements. Checksums detect drift. Independent review
must approve any revision.

Policy checks fix the published defaults and reject missing, mistyped or
undeclared fields. These files describe future options. They cannot grant
access or set a live user's timeouts. Packaging checks cover this repository's
simple Docker allowlist and expected Dockerfile and CI lines. They do not
interpret arbitrary Docker or workflow syntax.

A validation error goes to standard error with a nonzero exit. Success prints
counts and a repeatable input digest. The digest covers the required files
except the [evidence record](../evidence/README.md) itself. In sorted order,
hash each UTF-8 relative path, a zero byte, and the binary SHA-256 of its
file content into a single SHA-256 digest.

Tests edit temporary copies and exercise both accepted and rejected inputs.
Neither command launches a workload, follows external links, changes a gate
status, or needs credentials. The checks cover the declared bootstrap inputs
only. Docker builds, workflow execution, human review, and all runtime
acceptance require separate evidence.
