# Recording evidence

Keep private raw logs and artifacts in controlled storage. The local
`harness/evidence/local/` directory is ignored by Git and Docker. Review every
public summary for disclosure. Bind a result to the candidate commit or
pre-commit input digest, requirement and test versions, environment, UTC time,
command, observation, and artifact reference. Record failures and blockers too.

A baseline registry describes the initial state. Static validation results
belong in a separate record. They do not set acceptance status. Record hosted
and image results separately against the actual commit and workflow run.
Do not treat an exit code, a screenshot, or a fixture as live product evidence.
No product, hosted CI, or image result has been recorded in this baseline.

## Phase 0 static check

On 2027-01-01 from 08:24:59 to 08:25:01 UTC, the two
[documented commands](../scripts/README.md) ran locally on Linux with
Python 3.11.16, 3.12.16, 3.13.18, and 3.14.10. The scripts and inputs for
revision 2027-01-01 produced the same pre-commit SHA-256 on each interpreter.

```text
34980945949d76f2df2f710e5fe16b6558ce82b89fbe7761db55df274b78fc7f
```

The validator checked 67 files, including 19 TOML documents, four CSV
tables, and six workflow graphs. All 30 tests passed on each interpreter.
Rejection cases included duplicate IDs, a cycle, invalid handoff data,
unauthorized settings, and premature acceptance. This is static evidence
for H00-04. All 34 product criteria and 10 initial harness gate records
remain `not_run`. Local Docker smoke was blocked because Docker was absent.

## Revision 2027-01-01.2 static check

Local Linux: 68 files, six workflows; 35/35 validation tests passed on
Python 3.11, 3.12, 3.13, and 3.14. Validation digest: `e9e144a1621c7f6dbc5f687874f9c07412b5deded778f883e9f9eb55ce2fdb2e`.
The new three product criteria and all earlier criteria remain not_run.
No product runtime, Dot connection, Docker, or hosted CI was verified by this revision.

## Revision 2027-01-01.3 static check

Local Linux: 70 files, six workflows; 42/42 validation tests on
Python 3.11, 3.12, 3.13 and 3.14. Input digest: `91626229b9a8fe90cc21781bfd0b2b9d6ee4f61d018fb134c09c7983fd6034e6`.
All 42 product criteria and 10 harness gate records remain not_run.
This validates specifications only, not runtime security, Docker, or hosted CI.

## Revision 2027-01-01.4 static check

Local Linux: 71 files, six workflows; 47/47 validation tests passed on
Python 3.11, 3.12, 3.13 and 3.14. Input digest: `509577cac415b9dbdf89abcac58eb552a8ff1c2c8af60e5a8221dd65a4123133`.
All 47 product criteria and 10 harness gate records remain not_run.
This is static specification evidence only; no actual runtime or hosted CI.

## Revision 2027-01-02.1 static check

The clean local baseline at `aa5f06d` reproduced the previous digest and
47 tests on all four interpreters. The original product and gate registers,
license and third-party notices remain byte-identical to that commit.

On 2027-01-01 from 16:35:07 to 16:35:17 UTC, both [offline commands](../scripts/README.md)
ran on Linux against the proposed revision. All interpreters validated 83
files, including 24 TOML documents, five CSV tables and six workflow graphs.
Each produced the same pre-commit SHA-256.

```text
08b4837e9d87a56895ef7233b7a4d15cc6f28b47e85106c24a26544ada3dff81
```

| Python | Validator exit | Local unit tests |
| --- | --- | --- |
| 3.11.16 | 0 | 94 passed |
| 3.12.16 | 0 | 94 passed |
| 3.13.18 | 0 | 94 passed |
| 3.14.10 | 0 | 94 passed |

The rejection suite detected missing coverage, unauthorized flags, weakened
policies, missing prerequisites and packaging drift. A separate Python 3.12
run on a read-only temporary copy passed the same checks without changing
or adding input files.

All 82 product criteria and 10 harness gates remain `not_run`. These are
local static observations only. Independent review, an image run and hosted
CI evidence remain outstanding. No runtime, provider, release or outside
pilot ran. Both execution authorizations remain false.

## CI pin correction

Hosted run 53167721747 for `736a044` passed the container job but failed all
four Python jobs before their tests: the setup-python commit pin was incorrect.
The official v6.2.0 tag resolves to `a309ff8b426b58ec0e2a45f0f869d46889d02405`.
The corrected pin and independent negative test are recorded in
[memory/failures.csv](../memory/failures.csv). On 2027-01-01 (UTC), local
Python 3.11–3.14 each passed 95 tests and produced the same digest:

```text
24165931f6175213250247b876eaf47ecc2f74b9af68345a3bbc1c3fda609eb5
```

All product and harness acceptance statuses remain `not_run`. Hosted CI for
the corrected candidate must be checked separately.
