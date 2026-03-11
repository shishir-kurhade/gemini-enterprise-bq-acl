# Gemini Enterprise BigQuery ACL

End-to-end demo: connect a BigQuery table to a **Gemini Enterprise (Vertex AI Search)** app and propagate per-document ACL from BigQuery into the search index.

## What this does

1. Creates a BigQuery source table (`id`, `jsonData`, `acl_info` columns) from an existing telco support-ticket dataset
2. Creates a Vertex AI Search data store with `acl_enabled=True`
3. Imports all documents inline with per-document `AclInfo` (readers list)
4. Links the data store to a Gemini Enterprise engine
5. Verifies that search results are filtered by the caller's OAuth identity

## Key findings

- `acl_enabled` is **immutable** — must be set at data store creation, cannot be updated later
- ACL is enforced on the **OAuth caller's identity**, not the `user_info.user_id` field in `SearchRequest`
- `acl_info` in BigQuery must be a `RECORD/STRUCT` type (not `STRING`) so it exports as a JSON object
- Use `CONTENT_CONFIG_UNSPECIFIED` (not `NO_CONTENT`) for structured BQ data to keep search working
- Inline `ImportDocuments` is capped at 100 docs per request — batch into chunks
- `ListDocuments` and `GetDocument` are both blocked on ACL-enabled stores by design
- Initial search index build takes 30 min – few hours after first import

## Scripts

| Script | Purpose |
|---|---|
| `enable_acl_and_import.py` | Full pipeline: create BQ table → create ACL data store → import docs |
| `test_bq_gemini_enterprise.py` | Diagnostics: inspect app, list data stores, check ACL status, search |

## Setup

```bash
pip install google-cloud-discoveryengine google-cloud-bigquery google-cloud-storage
```

Requires Application Default Credentials with access to `vertex-ai-429517`.

```bash
gcloud auth application-default login
```

## Usage

```bash
# Full pipeline
python3 enable_acl_and_import.py

# Diagnostics / verification
python3 test_bq_gemini_enterprise.py
```

## Resources created

| Resource | ID |
|---|---|
| GCP Project | `vertex-ai-429517` |
| Gemini Enterprise App | `charter-demo-app-feb26_1771383352342` |
| Data store | `charter-bq-acl-ds-v4` (`acl_enabled=True`) |
| BQ source table | `telco_dwh.fact_support_tickets_acl_import` |
| Staging bucket | `gs://re-staging-bucket-kurhades-1754274983/bq-acl-staging` |
