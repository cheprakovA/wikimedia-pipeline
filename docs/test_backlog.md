# Wikimedia Pipeline — Test Backlog

Deferred on 2026-11-25. Resume when requested.

## Gold checkpoint and recovery

- [ ] `test_gold_checkpoint_unchanged_on_failure`: build Gold at Silver version 0, append to Silver, simulate a processing failure, assert checkpoint remains 0.
- [ ] `test_gold_retry_after_partial_write`: fail after at least one Gold mart is written; rerun and verify all marts reflect the new Silver version and checkpoint advances only after success.
- [ ] Test missing checkpoint with existing Gold tables: rebuild all marts.
- [ ] Test checkpoint round-trip, overwrite, missing file, malformed JSON, and temporary-file cleanup.

## Additional deferred checks

- [ ] Validate checkpoint and manifest payload types; reject invalid values.
- [ ] Test Bronze retry after successful MERGE but failed manifest save.
- [ ] Verify retention does not remove unprocessed raw files (requires retention logic review).
- [ ] Run the complete pytest suite after updating pipeline call signatures.

## Already implemented (reported or reviewed; full suite not verified)

- Gold skipped when Silver version is unchanged.
- Gold recalculated when Silver version changes.
- Gold rebuilt when a mart is missing.

## Known limitation

Silver version alone does not identify a recreated Delta table. Concurrent writes and table recreation are outside the current design assumptions.
