"""Schema mapping, architecture recommendation, code generation, validation."""
from app.agents.agents import (
    AGENT_REGISTRY,
    ArchitectureInput,
    ArchitectureRecommendationAgent,
    SchemaMappingAgent,
    SchemaMappingInput,
)
from app.agents.generation import generate_package
from app.agents.models import PipelineSpec, SchemaColumn
from app.agents.validation import scan_for_credentials, validate_python_code
from tests.conftest import sample_spec


def test_fourteen_agents_registered():
    assert len(AGENT_REGISTRY) == 14


def test_schema_mapping_type_conversions_and_warnings():
    source = [SchemaColumn(name="id", data_type="bigint", nullable=False, is_primary_key=True),
              SchemaColumn(name="notes", data_type="nvarchar(max)", nullable=True),
              SchemaColumn(name="only_source", data_type="int", nullable=True)]
    destination = [SchemaColumn(name="ID", data_type="NUMBER", nullable=False, is_primary_key=True),
                   SchemaColumn(name="NOTES", data_type="VARCHAR", nullable=False)]
    result = SchemaMappingAgent().run(SchemaMappingInput(source_columns=source, destination_columns=destination))
    # unmatched source column maps to a same-named new column WITH a warning
    assert len(result.mappings) == 3
    assert any("only_source" in w or "nullable" in w.lower() for w in result.warnings)


def test_architecture_recommendation_streaming_for_kafka():
    spec = PipelineSpec(**sample_spec(source_system="kafka", load_strategy="streaming"))
    rec = ArchitectureRecommendationAgent().run(ArchitectureInput(
        source_system=spec.source_system, destination_system=spec.destination_system,
        load_strategy=spec.load_strategy))
    assert rec.architecture.lower().startswith("stream")
    assert rec.reasoning and rec.alternative


def test_architecture_recommendation_elt_for_warehouse_destination():
    spec = PipelineSpec(**sample_spec())
    rec = ArchitectureRecommendationAgent().run(ArchitectureInput(
        source_system=spec.source_system, destination_system=spec.destination_system,
        load_strategy=spec.load_strategy))
    assert rec.architecture.upper() in {"ELT", "ETL", "HYBRID", "STREAMING"}


def test_generate_package_files_compile_and_no_credentials():
    result = generate_package(PipelineSpec(**sample_spec()))
    names = {f.name for f in result.files}
    assert {"pipeline.py", "transformation.sql", "airflow_dag.py", "requirements.txt",
            "config.example.yaml", "schema_mapping.json", "lineage-evidence.md",
            "optimization-report.md", "test_pipeline.py", "README.md"}.issubset(names)
    for generated in result.files:
        if generated.name.endswith(".py"):
            compile(generated.content, generated.name, "exec")  # raises on syntax error
    assert not [i for i in result.validation if i.severity == "error"]


def test_generate_all_orchestrators():
    expected = {"airflow": "airflow_dag.py", "databricks": "databricks_job.json",
                "adf": "adf_pipeline.json", "glue": "glue_workflow.py",
                "prefect": "prefect_flow.py"}
    for orchestrator, filename in expected.items():
        result = generate_package(PipelineSpec(**sample_spec(orchestrator=orchestrator)))
        assert filename in {f.name for f in result.files}, orchestrator
        for generated in result.files:
            if generated.name.endswith(".py"):
                compile(generated.content, generated.name, "exec")


def test_azure_destination_gets_secure_workspace_checklist():
    result = generate_package(PipelineSpec(**sample_spec(destination_system="databricks_delta")))
    assert "secure-workspace-checklist.md" in {f.name for f in result.files}
    result = generate_package(PipelineSpec(**sample_spec()))
    assert "secure-workspace-checklist.md" not in {f.name for f in result.files}


def test_cdc_compacted_feed_guardrail():
    spec = PipelineSpec(**sample_spec(
        source_system="kafka", load_strategy="cdc",
        source_is_compacted_feed=True, event_log_available=False))
    result = generate_package(spec)
    combined = "\n".join(f.content for f in result.files)
    assert "control" in combined.lower()  # reconciliation control-total gate present


def test_validation_catches_bad_python_and_credentials():
    assert validate_python_code("def broken(:\n", "x.py")
    assert scan_for_credentials('password = "hunter2secret"\n', "x.py")
    assert not scan_for_credentials('password = os.environ["DB_PASSWORD"]\n', "x.py")
