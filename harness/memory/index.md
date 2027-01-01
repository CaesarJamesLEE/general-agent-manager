# Verified memory

Use [decision references](architecture-decisions.md) and the
[failure register](failures.csv) for durable facts. Keep records scoped by
workspace and project. Link evidence and source revisions. Redact sensitive
data. Keep transcripts, raw logs, protected tests, and credentials outside
this repository. Revalidate a fact when its source changes.
