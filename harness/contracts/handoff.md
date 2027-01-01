# Handoff contract

The broker delivers one record to both authorized participants. Link the
event to its payload and match `task_id`, `attempt_id`, and `run_id`. Include
`from_role`, `to_role`, `status`, `summary`, `changes`, `test_result`,
`evidence`, `blocker`, and `next`. Changes and evidence are lists of scoped
references. Other fields are nonempty strings. Mark missing observations
unknown. Supply only context needed to act. Keep transcripts, raw credentials,
and protected test data out of the handoff.

The [example](../fixtures/handoff.toml) demonstrates a blocked attempt.
No handoff is sent by the harness.
