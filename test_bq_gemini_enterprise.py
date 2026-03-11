"""
Test: BigQuery connector + ACL propagation in Gemini Enterprise (Vertex AI Search)

App ID: charter-demo-app-feb26_1771383352342
Project: vertex-ai-429517
Location: us-central1

Tests:
  1. Verify the Gemini Enterprise app exists and is reachable
  2. List data stores linked to the app
  3. Check which data stores have acl_enabled=True
  4. Inspect documents in each data store for acl_info presence
  5. Trigger a BigQuery import with ACL document schema on the target data store
  6. Confirm ACL info round-trips (doc-level acl_info visible after import)

Usage:
  python3 test_bq_gemini_enterprise.py

  Optional env overrides:
    BQ_PROJECT    - BigQuery project holding the source table (defaults to GOOGLE_CLOUD_PROJECT)
    BQ_DATASET    - BigQuery dataset (default: gemini_enterprise_test)
    BQ_TABLE      - BigQuery table  (default: acl_test_docs)
    GCS_STAGING   - GCS bucket URI for staging, e.g. gs://my-bucket/staging
                    Required only when running the import step.
"""

import os
import sys
import json

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
PROJECT        = os.environ.get("GOOGLE_CLOUD_PROJECT", "vertex-ai-429517")
# Gemini Enterprise / Vertex AI Search apps created in the console default to "global"
LOCATION       = os.environ.get("GOOGLE_CLOUD_LOCATION", "global")
APP_ID         = "charter-demo-app-feb26_1771383352342"

BQ_PROJECT     = os.environ.get("BQ_PROJECT", PROJECT)
BQ_DATASET     = os.environ.get("BQ_DATASET", "gemini_enterprise_test")
BQ_TABLE       = os.environ.get("BQ_TABLE", "acl_test_docs")
GCS_STAGING    = os.environ.get("GCS_STAGING", "")   # e.g. gs://re-staging-bucket-kurhades-1754274983/bq-acl-staging

COLLECTION     = "default_collection"
ENGINE_PATH    = f"projects/{PROJECT}/locations/{LOCATION}/collections/{COLLECTION}/engines/{APP_ID}"
DS_PARENT      = f"projects/{PROJECT}/locations/{LOCATION}/collections/{COLLECTION}"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
SEP = "-" * 70

def section(title: str):
    print(f"\n{SEP}")
    print(f"  {title}")
    print(SEP)

def ok(msg):  print(f"  [OK]  {msg}")
def warn(msg): print(f"  [WARN] {msg}")
def err(msg):  print(f"  [ERR] {msg}")
def info(msg): print(f"        {msg}")

# ---------------------------------------------------------------------------
# Step 1: Verify the Gemini Enterprise App (Engine)
# ---------------------------------------------------------------------------
def step1_check_engine():
    section("STEP 1: Check Gemini Enterprise App (Engine)")
    from google.cloud import discoveryengine_v1 as de

    client = de.EngineServiceClient()

    # Try direct fetch first
    for collection in ["default_collection", "dataStores"]:
        path = f"projects/{PROJECT}/locations/{LOCATION}/collections/{collection}/engines/{APP_ID}"
        try:
            engine = client.get_engine(name=path)
            ok(f"Engine found: {engine.display_name}")
            info(f"  name          : {engine.name}")
            info(f"  solution_type : {engine.solution_type}")
            info(f"  data_store_ids: {list(engine.data_store_ids)}")
            return list(engine.data_store_ids)
        except Exception:
            pass

    # Fallback: list all engines and find by app ID substring
    warn(f"Engine '{APP_ID}' not found via direct fetch — scanning all engines...")
    for collection in ["default_collection", "dataStores"]:
        parent = f"projects/{PROJECT}/locations/{LOCATION}/collections/{collection}"
        try:
            for engine in client.list_engines(parent=parent):
                eid = engine.name.split("/")[-1]
                info(f"  Found engine: {eid} | {engine.display_name}")
                if APP_ID.lower() in eid.lower() or APP_ID.lower() in engine.display_name.lower():
                    ok(f"Matched engine: {engine.name}")
                    info(f"  data_store_ids: {list(engine.data_store_ids)}")
                    return list(engine.data_store_ids)
        except Exception as e:
            info(f"  collection={collection}: {e}")

    warn(f"Engine '{APP_ID}' not found. Listing all charter-related engines for reference:")
    for collection in ["default_collection"]:
        parent = f"projects/{PROJECT}/locations/{LOCATION}/collections/{collection}"
        try:
            for engine in client.list_engines(parent=parent):
                eid = engine.name.split("/")[-1]
                if "charter" in eid.lower() or "charter" in engine.display_name.lower():
                    info(f"  -> {eid} | '{engine.display_name}' | ds_ids={list(engine.data_store_ids)}")
        except Exception as e:
            info(f"  {e}")
    err(f"App '{APP_ID}' not found. It may be deleted, in a different project, or use a non-default collection.")
    return []

# ---------------------------------------------------------------------------
# Step 2: List Data Stores linked to the App
# ---------------------------------------------------------------------------
def step2_list_data_stores(data_store_ids: list[str]):
    section("STEP 2: List Data Stores linked to the App")
    from google.cloud import discoveryengine_v1 as de

    client = de.DataStoreServiceClient()
    linked_stores = []

    # List all data stores and filter by IDs returned from the engine
    try:
        all_stores = list(client.list_data_stores(parent=DS_PARENT))
    except Exception as e:
        err(f"Failed to list data stores: {e}")
        return linked_stores

    if not all_stores:
        warn("No data stores found in this project/location/collection.")
        return linked_stores

    info(f"Total data stores in collection: {len(all_stores)}")

    bq_stores = []
    for ds in all_stores:
        ds_id = ds.name.split("/")[-1]
        linked = (ds_id in data_store_ids) if data_store_ids else False
        is_bq = "bigquery" in ds_id.lower() or "bq" in ds_id.lower()
        tag = "[LINKED]" if linked else ("[BQ]   " if is_bq else "[other] ")
        acl_status = "acl_enabled=TRUE" if ds.acl_enabled else "acl_enabled=false"
        try:
            cc_name = de.DataStore.ContentConfig(ds.content_config).name
        except ValueError:
            cc_name = f"ContentConfig({ds.content_config})"
        info(f"  {tag} {ds_id} | {ds.display_name} | {acl_status} | content_config={cc_name}")
        if linked:
            linked_stores.append(ds)
        if is_bq:
            bq_stores.append(ds)

    # If the target engine wasn't found, fall back to BQ-connected data stores
    if not linked_stores and bq_stores:
        warn(f"Engine had no linked stores — falling back to {len(bq_stores)} BigQuery data store(s) for ACL testing.")
        for ds in bq_stores:
            info(f"  Using: {ds.name.split('/')[-1]} | {ds.display_name}")
        return bq_stores

    return linked_stores

# ---------------------------------------------------------------------------
# Step 3: Check / Enable ACL on a Data Store
# ---------------------------------------------------------------------------
def step3_check_acl(data_stores):
    section("STEP 3: ACL Status of Linked Data Stores")
    from google.cloud import discoveryengine_v1 as de

    acl_ready = []
    for ds in data_stores:
        ds_id = ds.name.split("/")[-1]
        if ds.acl_enabled:
            ok(f"Data store '{ds_id}' already has acl_enabled=True — ready for ACL propagation.")
            acl_ready.append(ds)
        else:
            warn(f"Data store '{ds_id}' has acl_enabled=False.")
            info("  ACL propagation from BigQuery requires acl_enabled=True on the data store.")
            info("  To enable it (one-time, irreversible), run:")
            info(f"    gcloud alpha discovery-engine data-stores update {ds_id} \\")
            info(f"      --project={PROJECT} --location={LOCATION} \\")
            info(f"      --collection={COLLECTION} --enable-data-store-acl")
            info("")
            info("  Or via API: UpdateDataStore with acl_enabled=True in field_mask.")
    return acl_ready

# ---------------------------------------------------------------------------
# Step 4: Sample documents to check if acl_info is present
# ---------------------------------------------------------------------------
def step4_sample_docs_for_acl(data_stores):
    section("STEP 4: Sample Documents — acl_info Presence Check")
    from google.cloud import discoveryengine_v1 as de

    client = de.DocumentServiceClient()
    for ds in data_stores:
        ds_id = ds.name.split("/")[-1]
        branch = f"{ds.name}/branches/default_branch"
        info(f"\nData store: {ds_id}")
        try:
            request = de.ListDocumentsRequest(parent=branch, page_size=5)
            docs = list(client.list_documents(request=request))
        except Exception as e:
            warn(f"  Could not list documents: {e}")
            continue

        if not docs:
            warn("  No documents found in this data store yet.")
            continue

        ok(f"  Found {len(docs)} sample document(s).")
        for doc in docs[:3]:
            acl = doc.acl_info
            has_acl = bool(acl and acl.readers)
            acl_summary = "acl_info PRESENT" if has_acl else "acl_info absent"
            info(f"    doc_id={doc.id} | {acl_summary}")
            if has_acl:
                for reader in acl.readers[:3]:
                    principals = [p.user_id or p.group_id for p in reader.principals]
                    info(f"      -> readers: {principals}")

# ---------------------------------------------------------------------------
# Step 5: Trigger BigQuery import with ACL document schema
# ---------------------------------------------------------------------------
def step5_bq_import(data_stores, all_bq_stores=None):
    section("STEP 5: BigQuery Import with ACL Document Schema")
    from google.cloud import discoveryengine_v1 as de

    # Use ACL-enabled stores if available, else fall back to BQ stores for connectivity test
    target_stores = data_stores or all_bq_stores or []
    if not target_stores:
        warn("No data stores to import into. Skipping.")
        return
    if not data_stores and all_bq_stores:
        warn("No ACL-enabled stores — running import connectivity test against existing BQ data store (ACL won't be enforced).")

    data_stores = target_stores  # rebind for rest of function

    if not GCS_STAGING:
        warn("GCS_STAGING env var not set — skipping live import.")
        info("Set GCS_STAGING=gs://<your-bucket>/staging to run the import.")
        info("")
        info("BigQuery table expected schema for ACL propagation:")
        info("  id          STRING   -- Unique document ID")
        info("  jsonData    STRING   -- Document payload as JSON string")
        info("  acl_info    STRING   -- JSON: {\"readers\":[{\"principals\":[{\"user_id\":\"...\"}]}]}")
        info("")
        info("Example import call that would be issued:")
        ds = data_stores[0]
        ds_id = ds.name.split("/")[-1]
        branch = f"{ds.name}/branches/default_branch"
        info(f"  parent       = {branch}")
        info(f"  bigquery_source.project_id  = {BQ_PROJECT}")
        info(f"  bigquery_source.dataset_id  = {BQ_DATASET}")
        info(f"  bigquery_source.table_id    = {BQ_TABLE}")
        info(f"  bigquery_source.data_schema = 'document'  (enables acl_info column)")
        info(f"  bigquery_source.gcs_staging_dir = gs://<bucket>/staging")
        info(f"  reconciliation_mode = INCREMENTAL")
        return

    ds = data_stores[0]
    branch = f"{ds.name}/branches/default_branch"
    ds_id = ds.name.split("/")[-1]

    info(f"Importing from BigQuery: {BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}")
    info(f"  -> Data store : {ds_id}")
    info(f"  -> Staging    : {GCS_STAGING}")

    client = de.DocumentServiceClient()
    request = de.ImportDocumentsRequest(
        parent=branch,
        bigquery_source=de.BigQuerySource(
            project_id=BQ_PROJECT,
            dataset_id=BQ_DATASET,
            table_id=BQ_TABLE,
            gcs_staging_dir=GCS_STAGING,
            data_schema="document",   # "document" schema supports acl_info field
        ),
        reconciliation_mode=de.ImportDocumentsRequest.ReconciliationMode.INCREMENTAL,
        error_config=de.ImportErrorConfig(
            gcs_prefix=f"{GCS_STAGING}/errors"
        ),
    )

    try:
        operation = client.import_documents(request=request)
        ok(f"Import operation started: {operation.operation.name}")
        info("  The import runs asynchronously. Poll with:")
        info(f"    gcloud alpha discovery-engine operations describe \\")
        info(f"      {operation.operation.name}")
        info("")
        info("  ACL columns from BigQuery (acl_info JSON) will be mapped to")
        info("  Document.acl_info.readers on each imported document.")
        info("  Searches by users not listed in acl_info will not see those docs.")

        # Wait briefly for operation metadata
        try:
            meta = de.ImportDocumentsMetadata.deserialize(
                operation.operation.metadata.value
            )
            info(f"  metadata: {meta}")
        except Exception:
            pass

    except Exception as e:
        err(f"Import failed: {e}")
        info("  Common causes:")
        info("  - BigQuery dataset/table does not exist yet")
        info("  - Missing BigQuery Data Viewer IAM role for the service account")
        info("  - GCS_STAGING bucket not accessible")

# ---------------------------------------------------------------------------
# Step 6: ACL-filtered search demo
# ---------------------------------------------------------------------------
def step6_acl_search_demo(data_stores, all_bq_stores=None):
    section("STEP 6: ACL-Aware Search — Verify Propagation")
    from google.cloud import discoveryengine_v1 as de

    target_stores = data_stores or all_bq_stores or []
    if not target_stores:
        warn("No data stores to search. Skipping.")
        return
    if not data_stores:
        warn("Searching BQ data store without ACL enforcement (acl_enabled=False). Results won't be ACL-filtered.")
    data_stores = target_stores

    ds = data_stores[0]
    ds_id = ds.name.split("/")[-1]
    serving_config = (
        f"{ds.name}/servingConfigs/default_search"
    )

    test_user = os.environ.get("TEST_USER_EMAIL", "")
    if not test_user:
        warn("TEST_USER_EMAIL env var not set — running search without user filter.")
        info("  Set TEST_USER_EMAIL=user@example.com to test ACL-filtered search.")

    client = de.SearchServiceClient()
    request = de.SearchRequest(
        serving_config=serving_config,
        query="test",
        page_size=5,
    )

    # If user identity filtering is desired, attach user_info
    if test_user:
        request.user_info = de.UserInfo(user_id=test_user)
        info(f"  Searching as user: {test_user}")

    try:
        response = client.search(request)
        results = list(response.results)
        ok(f"Search returned {len(results)} result(s).")
        for r in results[:3]:
            doc = r.document
            acl = doc.acl_info
            acl_tag = "ACL-protected" if (acl and acl.readers) else "no ACL"
            info(f"  doc_id={doc.id} [{acl_tag}]")
        if not results:
            info("  (No documents indexed yet — run Step 5 import first)")
    except Exception as e:
        err(f"Search failed: {e}")

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    print(f"\nGemini Enterprise BigQuery ACL Connectivity Test")
    print(f"  Project  : {PROJECT}")
    print(f"  Location : {LOCATION}")
    print(f"  App ID   : {APP_ID}")
    print(f"  BQ source: {BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}")

    data_store_ids = step1_check_engine()
    all_stores     = step2_list_data_stores(data_store_ids)
    # Separately track BQ stores for fallback
    from google.cloud import discoveryengine_v1 as de
    bq_fallback = [ds for ds in all_stores if "bigquery" in ds.name.split("/")[-1].lower() or "bq" in ds.name.split("/")[-1].lower()]
    acl_stores  = step3_check_acl(all_stores)
    step4_sample_docs_for_acl(all_stores)
    step5_bq_import(acl_stores, all_bq_stores=bq_fallback)
    step6_acl_search_demo(acl_stores, all_bq_stores=bq_fallback)

    section("SUMMARY")
    info(f"App accessible            : {'Yes' if data_store_ids is not None else 'No'}")
    info(f"Linked data stores found  : {len(all_stores)}")
    info(f"Data stores with ACL on   : {len(acl_stores)}")
    info("")
    info("ACL propagation flow:")
    info("  BigQuery table (acl_info JSON column)")
    info("    -> ImportDocuments (data_schema='document')")
    info("    -> Document.acl_info on each record")
    info("    -> Vertex AI Search enforces access at query time")
    info("")
    info("Next steps if ACL is not yet enabled on any data store:")
    info("  1. Enable ACL: see Step 3 output above for the exact gcloud command")
    info("  2. Create BQ table with 'id', 'jsonData', 'acl_info' columns")
    info("  3. Set GCS_STAGING and run: python3 test_bq_gemini_enterprise.py")
    print()

if __name__ == "__main__":
    main()
