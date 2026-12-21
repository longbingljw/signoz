# Diagnosis output storage

The AI Vision gateway authenticates each publisher and forwards OTLP over a
private hop. The default `legacy` mode retains the existing single trace table.
Existing installations stay in this mode, including new Spaces. This release
does not migrate or filter previously stored diagnostic spans.

## New installations

1. Use an empty telemetry database and prefix, or a dedicated fresh prefix.
   Fence old provider replicas and disable admission while initializing.
   A standalone old binary cannot check the mode or the new headers.
2. Configure `AIVISION_DIAGNOSIS_STORAGE_MODE=split` and a nonblank
   `AIVISION_DIAGNOSIS_STORAGE_KEY` distinct from `SIGNOZ_INGEST_INTERNAL_KEY`
   and `SIGNOZ_TRACE_DELETION_KEY`. The existing gateway ingest key is
   required. Keep the discovery credential internal. It grants no writes.
3. Start one provider first. The singleton in `<prefix>_diagnosis_storage`
   reserves the mode across implicit DDL commits. An incomplete initialization,
   wrong version or mode, or missing split storage stops startup. Verify and
   repair incomplete installations offline before admitting writers.
4. Check `GET /v1/diagnosis-storage` over the trusted internal connection with
   `X-AIVision-Diagnosis-Storage-Key`. For prefix `signoz`, the split descriptor is

   ```json
   {"schema_version":1,"installation_id":"38bcbd7c659140c893d01c2632fb9eec","mode":"split","prefix":"signoz","business_table":"signoz_traces","result_table":"signoz_diagnosis_outputs"}
   ```

   The provider generates a random 128-bit `installation_id` once, when
   reserving the mode. Both modes expose it as 32 lowercase hex characters.
   SQL readers must compare the descriptor ID against the stored ID in row
   `id=1` of `<prefix>_diagnosis_storage`. A matching mode and prefix alone can
   refer to another database. Preserve the ID across restarts and consistent
   restores. Never run a restored clone and its source as independent live
   installations sharing the same ID.

   The legacy descriptor names the business table for both roles. Access with
   a missing or unconfigured discovery key returns 401. A failed storage check
   returns 503. Check every replica, issuer, gateway and reader against the same
   database, prefix and mode before releasing traffic. Do not downgrade a split
   installation to a single-table binary.

## Write semantics

Split ingestion requires the gateway's `X-Signoz-Ingest-Key` and the single
header `X-AIVision-Diagnosis-Storage-Mode: split` on `POST /v1/traces`.
The verified resource boolean `aivision.internal.evidence_publisher=true` and
`aivision.ingest.key_id=agentlens` must agree. A business resource may carry
lookalike names and attributes. Every trusted span must be an independent
`agentlens` root with a verified organization, Space and Agent. The provider
checks typed attributes for `diagnosis_record` and `task_stats` and leaves the
body opaque. The gateway must reject malformed publishers before batching.

In one transaction, acquire the projection maintenance lock, sorted Agent gates
and source ownership locks, then business source revisions. Only business
spans affect projections, usage, media and sampling. Both destinations commit
together. Replaying an identical scoped output is safe. Reusing its physical
key with different contents returns 409 and rolls back the batch. Feedback
uses a new physical key and preserves the logical record UUID. Explicit lock
errors receive at most two local retries. A blocked withdrawal gate returns
503 with a retry hint. A successful gateway flush does not confirm readback.

Native deletion retains the business ownership and gate protocol. Links point
to evidence in the active result table. The deletion transaction checks exact
lineage before removing linked outputs. A stale source generation cannot
republish a withdrawn artifact. Output IDs never confer business ownership.
The existing deletion credential and epoch settings control availability.

Back up and restore the complete prefix consistently, including mode, original
spans, diagnosis outputs, evidence associations, ownership, withdrawal markers,
media and projections. Apply the deployment's diagnostic retention policy to
the output table and keep associations consistent. A missing linked artifact
can block source deletion. Do not expire replay markers independently.

## Verification

Run `go test ./pkg/ingest`. Optionally set `AIVISION_DIAGNOSIS_FIXTURE` to
AI Vision's `agentlens/tests/fixtures/diagnosis_storage/v1.json` for the pinned
cross-repository cases. Use dedicated disposable MySQL-compatible test databases
only. With `SIGNOZ_TEST_SEEKDB_DSN` or `SIGNOZ_TEST_OCEANBASE_DSN`, run
`go test -count=1 -run TestDiagnosisStorageDB ./pkg/ingest`. These tests
create and drop tables under temporary per-test prefixes.
