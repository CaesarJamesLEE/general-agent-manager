# Restore a candidate

1. Stop promotion. Pin the failed tree, evidence, working changes, and last
   verified restore point. Preserve untracked user files separately.
2. Reproduce the failure in an isolated worktree. Restore code and configuration
   there. Back up data before testing a versioned migration or rollback.
3. Compare user files, data integrity, schema, settings, policies and
   protected test and source versions. Apply the [checkpoint rules](../contracts/checkpoint.md)
   to pending effects, locks, deadlines and revocations. Never restore stale
   grants. Run the original failing test and all applicable regressions.
4. Require independent review before resuming. Preserve failed evidence.
   For published changes, use a corrective commit and a new release if authorized.
   Never reset shared history, replace tags, or discard user edits.
