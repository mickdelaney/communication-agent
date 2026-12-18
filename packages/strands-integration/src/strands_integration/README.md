# Strands integration helpers

This module contains small, storage-agnostic helpers for running Strands agents
across explicit checkpoints and for saving immutable session snapshots. It does
not provide a worker, queue, workflow engine, or database adapter. The caller
owns scheduling, durable task state, tool idempotency, retries, and restoration
of the selected session archive.

The package currently contains:

- `advance(agent, data, initial_prompt)` — runs one Strands invocation from a
  new prompt or resumes from a serialized checkpoint. It returns the updated
  checkpoint and messages, sequence, usage, and message SHA-256. At an
  `after_model` checkpoint it also exposes the model's pending tool calls.
- `SessionArchive` — writes an immutable Strands session snapshot to a local
  directory or an S3-compatible store. Each archive key includes the task run,
  sequence, a message digest, and a random suffix.
- `json_sha256(value)` — returns a SHA-256 fingerprint of compact JSON with
  sorted object keys.

## Checkpoint runner

`advance` runs one Strands invocation to the next configured checkpoint or
until the turn completes. Create the agent with `checkpointing=True`. Strands
checkpoints are pause markers, not conversation snapshots, so configure a
session manager or restore the matching message history before resuming:

```python
from strands_integration import advance

state = advance(agent, state, initial_prompt='Research this company')
```

On the first call, `advance` sends `initial_prompt`. If `state` contains a
checkpoint under the package-defined `checkpoint` key, it validates and passes
the serialized marker back through Strands' experimental `checkpointResume`
prompt protocol. The helper preserves other fields in `state`, increments the
sequence, and updates its Strands result fields. The caller persists this
returned mapping and decides when to resume it. The helper does not itself save
state or execute a separate durable tool protocol.

The checkpoint API comes from Strands' experimental checkpoint feature and is
version-sensitive. This workspace pins `strands-agents` to 1.64.0; review the
checkpoint API and rerun recovery tests when changing that pin.

## Session archives

`SessionArchive` supports `backend="file"` and `backend="s3"`. S3 mode requires
a bucket and a non-empty prefix. It uses the AWS credential chain and accepts
`AGENT_S3_ENDPOINT` for S3-compatible services such as RustFS. File mode stores
snapshots below the supplied `directory`.

`save()` records a `durable_boundary` in the agent state, creates a new archive
key, and syncs the agent session to that key. `manager(session_id=..., key=...)`
creates a Strands file or S3 session manager for a specific archive. The
caller chooses which committed checkpoint and archive key to restore; the
checkpoint itself does not contain the message history.

## Current scope

These helpers are not yet connected to the Dapr workflow adapter or the
PostgreSQL process manager. In particular, `advance()` does not persist its
return value, execute an external tool protocol, or make model/tool side
effects exactly once. See the [resilience design](../../../../docs/architecture/strands-dapr-resilience.md)
for the adapter comparison and remaining integration work.
