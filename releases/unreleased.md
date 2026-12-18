# Unreleased

### Fixed

- PB9 live instances can be materialized on minimal VPS installations without FastAPI. Cluster Sync now shares framework-independent bundle validation, bounded reads and atomic publication with the Run APIs, including safe control changes during runtime updates. Existing HTTP errors, private-file checks and rollback behavior are preserved.
