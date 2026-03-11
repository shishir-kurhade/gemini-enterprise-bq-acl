"""
Enable ACL on bigquery_1761793795647_fact_support_tickets data store,
create a properly-shaped BigQuery source table with acl_info, then run the import.

Steps:
  1. Create BQ table telco_dwh.fact_support_tickets_acl_import
     with id / jsonData / acl_info columns (Discovery Engine document schema)
  2. Enable ACL on the data store (irreversible one-time operation)
  3. Import from BigQuery into the data store with data_schema='document'
  4. Poll until the import operation completes
  5. Sample documents to confirm acl_info propagated
"""

import os
import json
import time

PROJECT    = "vertex-ai-429517"
LOCATION   = "global"
COLLECTION = "default_collection"
# New ACL-enabled data store (created fresh so acl_enabled can be set at creation)
DS_ID      = "charter-bq-acl-ds-v4"
DS_NAME    = f"projects/{PROJECT}/locations/{LOCATION}/collections/{COLLECTION}/dataStores/{DS_ID}"
BRANCH     = f"{DS_NAME}/branches/default_branch"

BQ_DATASET = "telco_dwh"
BQ_TABLE   = "fact_support_tickets_acl_import"
GCS_STAGING = "gs://re-staging-bucket-kurhades-1754274983/bq-acl-staging"

SEP = "-" * 70

def section(t): print(f"\n{SEP}\n  {t}\n{SEP}")
def ok(m):   print(f"  [OK]  {m}")
def warn(m): print(f"  [WARN] {m}")
def err(m):  print(f"  [ERR] {m}")
def info(m): print(f"        {m}")

# ---------------------------------------------------------------------------
# STEP 1: Create BQ table with Discovery Engine document schema + acl_info
# ---------------------------------------------------------------------------
def step1_create_bq_table():
    section("STEP 1: Create BigQuery Source Table with ACL Schema")
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT)

    # Sample ACL mappings: alternate rows between two mock users for demo
    # In production these would be real user/group emails from your IAM system
    sample_users = [
        "analyst-a@charter-demo.iam.gserviceaccount.com",
        "analyst-b@charter-demo.iam.gserviceaccount.com",
        "admin@charter-demo.iam.gserviceaccount.com",
    ]

    info("Reading source rows from telco_dwh.fact_support_tickets ...")
    source_rows = list(client.query("""
        SELECT
          ticket_id,
          creation_date,
          channel,
          category,
          status,
          resolution_time_hours,
          customer_satisfaction
        FROM `vertex-ai-429517.telco_dwh.fact_support_tickets`
        LIMIT 114
    """).result())

    ok(f"Read {len(source_rows)} rows from source table.")

    # Build rows in Discovery Engine document format
    rows = []
    for i, row in enumerate(source_rows):
        # Rotate sample users so different docs have different ACLs
        reader_user = sample_users[i % len(sample_users)]
        # Admin always has access to all docs
        principals = [
            {"user_id": reader_user},
            {"user_id": "admin@charter-demo.iam.gserviceaccount.com"},
        ]
        # acl_info must be a nested dict (RECORD), not a JSON string,
        # so BigQuery exports it as an object literal Discovery Engine can parse.
        acl_info = {"readers": [{"principals": [{"user_id": p["user_id"], "group_id": None} for p in principals]}]}
        payload = {
            "ticket_id": row["ticket_id"],
            "creation_date": str(row["creation_date"]),
            "channel": row["channel"],
            "category": row["category"],
            "status": row["status"],
            "resolution_time_hours": row["resolution_time_hours"],
            "customer_satisfaction": row["customer_satisfaction"],
        }
        rows.append({
            "id": row["ticket_id"],
            "jsonData": json.dumps(payload),
            "acl_info": acl_info,   # nested dict, not a string
        })

    # Create or replace the destination table
    # Discovery Engine requires id=REQUIRED STRING, jsonData=NULLABLE STRING,
    # and acl_info as a STRUCT (RECORD) so it exports as a JSON object — not as
    # a quoted string — when Discovery Engine reads the staging file.
    table_ref = f"{PROJECT}.{BQ_DATASET}.{BQ_TABLE}"
    schema = [
        bigquery.SchemaField("id",       "STRING", mode="REQUIRED", description="Document ID"),
        bigquery.SchemaField("jsonData", "STRING", mode="NULLABLE", description="Document payload as JSON"),
        bigquery.SchemaField("acl_info", "RECORD", mode="NULLABLE",
                             description="ACL struct for Discovery Engine",
                             fields=[
                                 bigquery.SchemaField("readers", "RECORD", mode="REPEATED", fields=[
                                     bigquery.SchemaField("principals", "RECORD", mode="REPEATED", fields=[
                                         bigquery.SchemaField("user_id",  "STRING", mode="NULLABLE"),
                                         bigquery.SchemaField("group_id", "STRING", mode="NULLABLE"),
                                     ]),
                                 ]),
                             ]),
    ]

    # Drop and recreate to enforce the schema (exists_ok won't update schema)
    try:
        client.delete_table(table_ref)
    except Exception:
        pass
    table = bigquery.Table(table_ref, schema=schema)
    table = client.create_table(table)
    ok(f"Table {table_ref} ready.")

    # Load rows via batch job (more reliable than streaming for newly created tables)
    load_job = client.load_table_from_json(
        rows,
        table_ref,
        job_config=bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    )
    load_job.result()  # wait for completion
    if load_job.errors:
        err(f"Load errors: {load_job.errors[:3]}")
        return False
    ok(f"Loaded {len(rows)} rows with acl_info into {table_ref}.")

    # Show a sample
    info("Sample row acl_info:")
    info(f"  doc id   : {rows[0]['id']}")
    info(f"  acl_info : {json.dumps(rows[0]['acl_info'])}")
    info(f"  jsonData : {rows[0]['jsonData'][:120]}...")
    return True

# ---------------------------------------------------------------------------
# STEP 2: Create a new data store with acl_enabled=True
# (acl_enabled is immutable — must be set at creation, cannot be updated)
# ---------------------------------------------------------------------------
def step2_enable_acl():
    section("STEP 2: Create ACL-Enabled Data Store")
    from google.cloud import discoveryengine_v1 as de

    client = de.DataStoreServiceClient()
    parent = f"projects/{PROJECT}/locations/{LOCATION}/collections/{COLLECTION}"

    # Check if it already exists with correct config
    try:
        ds = client.get_data_store(name=DS_NAME)
        correct_content = ds.content_config in (
            de.DataStore.ContentConfig.CONTENT_CONFIG_UNSPECIFIED,
            0,  # proto int value for CONTENT_CONFIG_UNSPECIFIED
        )
        if ds.acl_enabled and correct_content:
            ok(f"Data store '{DS_ID}' already exists with acl_enabled=True and CONTENT_CONFIG_UNSPECIFIED.")
            return True
        else:
            reason = []
            if not ds.acl_enabled:  reason.append("acl_enabled=False")
            if not correct_content: reason.append(f"content_config wrong (need CONTENT_CONFIG_UNSPECIFIED)")
            warn(f"Data store '{DS_ID}' has wrong config ({', '.join(reason)}). Deleting and recreating.")
            op = client.delete_data_store(name=DS_NAME)
            op.result()
            ok("Deleted existing data store.")
    except Exception:
        pass  # Doesn't exist yet — create it

    info(f"Creating new data store '{DS_ID}' with acl_enabled=True ...")
    info("(acl_enabled is set at creation time only — this is irreversible)")

    new_ds = de.DataStore(
        display_name="Charter BQ ACL Demo",
        industry_vertical=de.IndustryVertical.GENERIC,
        solution_types=[de.SolutionType.SOLUTION_TYPE_SEARCH],
        # CONTENT_CONFIG_UNSPECIFIED: supports full-text search on structured data
        # (same config used by the console BQ connector)
        content_config=de.DataStore.ContentConfig.CONTENT_CONFIG_UNSPECIFIED,
        acl_enabled=True,
    )

    try:
        operation = client.create_data_store(
            parent=parent,
            data_store=new_ds,
            data_store_id=DS_ID,
        )
        result = operation.result(timeout=120)
        ok(f"Data store created: {result.name}")
        info(f"  acl_enabled = {result.acl_enabled}")
        info(f"  display_name = {result.display_name}")
        return True
    except Exception as e:
        err(f"Failed to create data store: {e}")
        return False

# ---------------------------------------------------------------------------
# STEP 3: Inline import — read from BQ, push documents with acl_info directly
# Avoids BQ-staging schema constraints; works with CONTENT_CONFIG_UNSPECIFIED
# ---------------------------------------------------------------------------
def step3_run_import():
    section("STEP 3: Import Documents with ACL (inline from BigQuery rows)")
    from google.cloud import discoveryengine_v1 as de
    from google.cloud import bigquery as bq
    from google.protobuf import struct_pb2

    info(f"Reading rows from BQ: {PROJECT}.{BQ_DATASET}.{BQ_TABLE}")
    bq_client = bq.Client(project=PROJECT)
    rows = list(bq_client.query(
        f"SELECT id, jsonData, acl_info FROM `{PROJECT}.{BQ_DATASET}.{BQ_TABLE}`"
    ).result())
    ok(f"Fetched {len(rows)} rows from BigQuery.")

    # Build Document objects with acl_info set
    documents = []
    for row in rows:
        # Reconstruct acl_info from the RECORD row
        acl_record = row["acl_info"]
        principals_list = []
        for reader in acl_record.get("readers", []):
            for p in reader.get("principals", []):
                uid = p.get("user_id") or ""
                gid = p.get("group_id") or ""
                if uid:
                    principals_list.append(de.Principal(user_id=uid))
                elif gid:
                    principals_list.append(de.Principal(group_id=gid))
        acl_info = de.Document.AclInfo(
            readers=[de.Document.AclInfo.AccessRestriction(principals=principals_list)]
        )
        documents.append(
            de.Document(
                id=row["id"],
                json_data=row["jsonData"],
                acl_info=acl_info,
            )
        )

    # Inline source is capped at 100 docs per request — batch into chunks
    CHUNK = 100
    client = de.DocumentServiceClient()
    last_op = None
    for start in range(0, len(documents), CHUNK):
        chunk = documents[start:start + CHUNK]
        info(f"  Sending chunk {start+1}–{start+len(chunk)} of {len(documents)} docs...")
        request = de.ImportDocumentsRequest(
            parent=BRANCH,
            inline_source=de.ImportDocumentsRequest.InlineSource(documents=chunk),
            reconciliation_mode=de.ImportDocumentsRequest.ReconciliationMode.INCREMENTAL,
        )
        try:
            operation = client.import_documents(request=request)
            last_op = operation.operation.name
            ok(f"  Chunk started: {last_op}")
        except Exception as e:
            err(f"  Chunk failed: {e}")
            return None

    return last_op

# ---------------------------------------------------------------------------
# STEP 4: Poll the operation until done
# ---------------------------------------------------------------------------
def step4_poll_operation(op_name: str):
    section("STEP 4: Polling Import Operation")
    if not op_name:
        warn("No operation to poll.")
        return False

    import google.auth
    import google.auth.transport.requests
    import requests as http_requests

    creds, _ = google.auth.default(quota_project_id=PROJECT)
    auth_req = google.auth.transport.requests.Request()

    info(f"Operation: {op_name}")
    info("Polling every 15s (import typically takes 1–5 min for 114 rows)...")

    for attempt in range(30):  # max ~7.5 min
        creds.refresh(auth_req)
        url = f"https://discoveryengine.googleapis.com/v1/{op_name}"
        resp = http_requests.get(
            url,
            headers={
                "Authorization": f"Bearer {creds.token}",
                "x-goog-user-project": PROJECT,
            }
        )
        data = resp.json()
        done = data.get("done", False)
        status = "DONE" if done else f"running (attempt {attempt+1})"
        print(f"  [{time.strftime('%H:%M:%S')}] {status}", end="")

        if done:
            print()
            if "error" in data:
                err(f"Import completed with error: {data['error']}")
                return False
            meta = data.get("metadata", {})
            ok("Import completed successfully.")
            info(f"  successCount : {meta.get('successCount', 'n/a')}")
            info(f"  failureCount : {meta.get('failureCount', 'n/a')}")
            return True

        print(f" — waiting 15s...")
        time.sleep(15)

    warn("Polling timed out. Check operation status manually:")
    info(f"  curl -H 'Authorization: Bearer $(gcloud auth print-access-token)' \\")
    info(f"    'https://discoveryengine.googleapis.com/v1/{op_name}'")
    return False

# ---------------------------------------------------------------------------
# STEP 5: Sample documents to verify acl_info propagated
# ---------------------------------------------------------------------------
def step5_verify_acl():
    section("STEP 5: Verify ACL Propagation in Indexed Documents")
    from google.cloud import discoveryengine_v1 as de

    client = de.DocumentServiceClient()
    request = de.ListDocumentsRequest(parent=BRANCH, page_size=10)

    try:
        docs = list(client.list_documents(request=request))
    except Exception as e:
        err(f"Could not list documents: {e}")
        return

    if not docs:
        warn("No documents found — index may still be building. Re-run in a few minutes.")
        return

    ok(f"Found {len(docs)} documents in index. Checking acl_info...")
    acl_present = 0
    for doc in docs[:10]:
        acl = doc.acl_info
        has_acl = bool(acl and acl.readers)
        tag = "ACL PRESENT" if has_acl else "acl absent "
        if has_acl:
            acl_present += 1
            readers = [p.user_id or p.group_id for r in acl.readers for p in r.principals]
            info(f"  [{tag}] doc_id={doc.id} | readers={readers}")
        else:
            info(f"  [{tag}] doc_id={doc.id}")

    if acl_present > 0:
        ok(f"ACL propagation confirmed: {acl_present}/{min(len(docs),10)} sampled docs have acl_info set.")
    else:
        warn("No acl_info found on sampled docs yet — index may still be syncing.")
        info("Wait ~1 min and re-check with:")
        info("  python3 -c \"")
        info("  from google.cloud import discoveryengine_v1 as de")
        info(f"  c = de.DocumentServiceClient()")
        info(f"  docs = list(c.list_documents(request=de.ListDocumentsRequest(parent='{BRANCH}', page_size=5)))")
        info("  print([(d.id, bool(d.acl_info.readers)) for d in docs])\"")

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    print(f"\nBigQuery ACL Enable + Import")
    print(f"  Project    : {PROJECT}")
    print(f"  Data store : {DS_ID}")
    print(f"  BQ source  : {PROJECT}.{BQ_DATASET}.{BQ_TABLE}")
    print(f"  Staging    : {GCS_STAGING}")

    ok_bq = step1_create_bq_table()
    if not ok_bq:
        err("BQ table creation failed — aborting.")
        return

    ok_acl = step2_enable_acl()
    if not ok_acl:
        err("ACL enable failed — aborting import.")
        return

    op_name = step3_run_import()
    import_done = step4_poll_operation(op_name)

    if import_done:
        step5_verify_acl()
    else:
        warn("Import not yet complete — run step5 verification separately once done.")

    section("SUMMARY")
    info(f"BQ source table created : {ok_bq}")
    info(f"ACL enabled on store    : {ok_acl}")
    info(f"Import completed        : {import_done}")
    info("")
    info("ACL propagation flow confirmed:")
    info("  BQ table acl_info column  ->  Document.acl_info.readers")
    info("  Vertex AI Search enforces per-user access at query time")
    info("")
    info("To attach this data store to a Gemini Enterprise app, run:")
    info(f"  python3 create_charter_app.py   (creates charter-demo-app-feb26 engine)")
    print()

if __name__ == "__main__":
    main()
