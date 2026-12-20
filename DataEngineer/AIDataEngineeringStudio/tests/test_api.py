"""API endpoints via TestClient: health, auth/RBAC, connections, pipelines."""
import io
import zipfile

from tests.conftest import ADMIN, ENGINEER, VIEWER, sample_spec


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok" and body["connectors"] >= 11 and body["agents"] == 14


def test_connectors_catalog(client):
    response = client.get("/connectors")
    assert response.status_code == 200
    systems = {c["system_id"] for c in response.json()}
    assert "snowflake" in systems and "csv_file" in systems


def test_auth_required_and_rbac(client):
    assert client.get("/connections").status_code == 401
    assert client.get("/connections", headers=VIEWER).status_code == 200
    # Viewer cannot create; engineer can.
    payload = {"name": "sf", "system": "snowflake", "role": "destination",
               "fields": {"account": "xy12345", "username": "svc",
                          "password": "env:SNOWFLAKE_PASSWORD"}}
    assert client.post("/connections", json=payload, headers=VIEWER).status_code == 403
    created = client.post("/connections", json=payload, headers=ENGINEER)
    assert created.status_code == 200
    connection_id = created.json()["id"]
    # Only admin deletes.
    assert client.delete(f"/connections/{connection_id}", headers=ENGINEER).status_code == 403
    assert client.delete(f"/connections/{connection_id}", headers=ADMIN).status_code == 200


def test_raw_secret_rejected(client):
    payload = {"name": "bad", "system": "snowflake", "role": "destination",
               "fields": {"account": "xy12345", "username": "svc", "password": "hunter2"}}
    assert client.post("/connections", json=payload, headers=ENGINEER).status_code == 422


def test_test_connection_honest_status(client):
    response = client.post(
        "/connections/test",
        json={"system": "sql_server",
              "fields": {"host": "nonexistent.invalid", "database": "db",
                         "username": "u", "password": "env:STUDIO_TEST_SECRET"}},
        headers=ENGINEER,
    )
    assert response.status_code == 200
    assert response.json()["success"] is False


def test_generate_and_zip_and_validate(client):
    response = client.post("/pipelines/generate", json=sample_spec(), headers=ENGINEER)
    assert response.status_code == 200
    names = {f["name"] for f in response.json()["files"]}
    assert "pipeline.py" in names and "lineage-evidence.md" in names

    response = client.post("/pipelines/generate.zip", json=sample_spec(), headers=ENGINEER)
    assert response.status_code == 200
    archive = zipfile.ZipFile(io.BytesIO(response.content))
    assert "pipeline.py" in archive.namelist()

    response = client.post("/pipelines/validate", json=sample_spec(), headers=VIEWER)
    assert response.status_code == 200 and response.json()["valid"] is True


def test_pipeline_crud_execute_lineage(client):
    created = client.post("/pipelines", json={"name": "orders", "spec": sample_spec()},
                          headers=ENGINEER)
    assert created.status_code == 200
    pipeline_id = created.json()["id"]

    executed = client.post(f"/pipelines/{pipeline_id}/execute", headers=ENGINEER)
    assert executed.status_code == 200
    body = executed.json()
    assert body["status"] == "dry_run_passed" and body["executor"] == "local_dry_run"
    assert body["records_loaded"] is None  # never invented

    executions = client.get("/executions", headers=VIEWER)
    assert executions.status_code == 200 and len(executions.json()) >= 1

    lineage = client.get("/lineage", params={"pipeline_name": "orders_to_snowflake"},
                         headers=VIEWER)
    assert lineage.status_code == 200 and len(lineage.json()) == 2


def test_recommend_and_map_and_optimization(client):
    rec = client.post("/pipelines/recommend-architecture", json=sample_spec(), headers=VIEWER)
    assert rec.status_code == 200 and rec.json()["architecture"]

    mapped = client.post("/pipelines/map-schema", json={
        "source_columns": [{"name": "id", "data_type": "bigint", "nullable": False}],
        "destination_columns": [{"name": "ID", "data_type": "NUMBER", "nullable": False}],
    }, headers=VIEWER)
    assert mapped.status_code == 200 and len(mapped.json()["mappings"]) == 1

    report = client.post("/optimization/report", json=sample_spec(), headers=VIEWER)
    assert report.status_code == 200 and "approximate" in report.json()["report_markdown"].lower()
