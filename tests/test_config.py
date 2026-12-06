from __future__ import annotations

import yaml

from common.config import REPO_ROOT, IngestSettings, load_pipeline_yaml, pipeline_yaml_to_env


def test_pipeline_yaml_round_trips_to_settings():
    settings = IngestSettings.from_env(pipeline_yaml_to_env(load_pipeline_yaml()))
    assert settings.source_base_url == "https://static.nhtsa.gov/odi/ffdd/cmpl"
    assert settings.product_types == ("V",)
    assert "VEHICLE_OPERATOR" in settings.drop_fields
    assert settings.bronze_prefix.endswith("/")
    assert settings.bucket is None


def test_bronze_prefix_gets_trailing_slash():
    settings = IngestSettings.from_env({"NHTSA_BASE_URL": "https://x/", "BRONZE_PREFIX": "bronze/c"})
    assert settings.bronze_prefix == "bronze/c/"
    assert settings.source_base_url == "https://x"


def test_components_yaml_maps_each_raw_name_once():
    cfg = yaml.safe_load((REPO_ROOT / "config" / "components.yaml").read_text())
    raw = [name for names in cfg["groups"].values() for name in names]
    assert len(raw) == len(set(raw)), "a raw NHTSA name is mapped to two groups"
    assert cfg["fallback_group"] in cfg["groups"]


def test_terraform_lambda_env_matches_python_config():
    """infra/main/lambda.tf must pass exactly the env vars that pipeline_yaml_to_env() produces."""
    import re  # noqa: PLC0415

    tf = (REPO_ROOT / "infra" / "main" / "lambda.tf").read_text()
    block = tf.split("ingest_env = {", 1)[1].split("}", 1)[0]
    tf_keys = set(re.findall(r"^\s*([A-Z_]+)\s*=", block, flags=re.MULTILINE))
    py_keys = set(pipeline_yaml_to_env(load_pipeline_yaml())) | {"LAKE_BUCKET"}
    assert tf_keys == py_keys
