# Harness acceptance

The [register](index.toml) contains ten mandatory Phase 0 checks. Its
references are review inputs relative to the harness directory. The baseline
records `not_run` for all gates. The [validator](../scripts/README.md) tests
H00-04 and the machine-checkable parts of several other gates. It never writes
a verdict. Record what actually ran in [evidence](../evidence/README.md).

Reviewers must separately verify scope, source fidelity and observed behavior.
The register retains its original revision. For the current review also use
the [mandatory supplement](../specs/acceptance-fd.csv) alongside the
[original product matrix](../specs/acceptance.csv) and the
[declaration tests](../scripts/test_declarations.py) alongside H00-04.
A passing workflow cannot certify any product criterion.
