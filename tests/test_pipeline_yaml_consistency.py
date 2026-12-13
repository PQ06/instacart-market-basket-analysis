"""Contract tests ensuring all modules load their defaults from config/pipeline.yaml."""

from __future__ import annotations

import pytest

from src.common.runtime import REPOSITORY_ROOT, config_section, read_yaml_mapping
from src.module1.config import SyntheticConfig
from src.module2.config import Config as Module2Config
from src.module3.config import Config as Module3Config
from src.module4.als import ALSParams
from src.module4.config import Config as Module4Config
from src.module4.hybrid.config import HybridRankingConfig


def test_modules_load_single_source_of_truth_from_pipeline_yaml():
    root = read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml")
    synth_yaml = config_section(root, "synthesis")
    stream_yaml = config_section(root, "streaming")
    als_yaml = config_section(root, "models", "als")
    graph_yaml = config_section(root, "models", "graph")
    hybrid_yaml = config_section(root, "models", "hybrid")
    full_profile = config_section(root, "profiles", "full")

    synth = SyntheticConfig.from_pipeline_config()
    assert synth.scatter_window_weeks == int(synth_yaml["scatter_weeks"])
    assert synth.seed == int(synth_yaml["seed"])
    assert synth.limit_users is None

    m2 = Module2Config.from_pipeline_config()
    assert m2.shuffle_partitions == int(full_profile["shuffle_partitions"])
    assert m2.executor_memory == str(full_profile["executor_memory"])
    assert m2.executor_cores == int(full_profile["executor_cores"])
    assert m2.total_cores == int(full_profile["total_cores"])

    m3 = Module3Config.from_pipeline_config()
    assert m3.window_short == stream_yaml["window_short"]
    assert m3.window_long == stream_yaml["window_long"]
    assert m3.slide == stream_yaml["slide"]
    assert m3.watermark == stream_yaml["watermark"]
    assert m3.trigger_interval == stream_yaml["trigger_interval"]
    assert m3.spark_total_cores == int(stream_yaml["spark_total_cores"])
    assert m3.spark_executor_cores == int(stream_yaml["spark_executor_cores"])
    assert m3.spark_executor_memory == str(stream_yaml["spark_executor_memory"])
    assert m3.spark_driver_memory == str(stream_yaml["spark_driver_memory"])

    m4 = Module4Config.from_pipeline_config()
    assert m4.recommendation_k == int(als_yaml["recommendation_k"])
    assert m4.als_blocks == int(als_yaml["als_blocks"])
    assert m4.shuffle_partitions == int(full_profile["shuffle_partitions"])
    assert m4.executor_memory == str(full_profile["executor_memory"])
    assert m4.driver_memory == str(full_profile["driver_memory"])
    assert m4.graph_min_edge_weight == int(graph_yaml["min_edge_weight"])
    assert m4.graph_partitions == int(graph_yaml["partitions"])

    assert ALSParams().strength_col == str(als_yaml["strength_col"])

    hy = HybridRankingConfig.from_pipeline_config()
    assert (hy.alpha, hy.beta, hy.gamma) == (
        float(hybrid_yaml["alpha"]),
        float(hybrid_yaml["beta"]),
        float(hybrid_yaml["gamma"]),
    )

    # Unified full dataset profile across Batch, Streaming, ALS, GraphFrames, and Serving
    assert int(config_section(root, "analytics")["min_support"]) == 100
    assert not {"als_blocks", "pilot_users", "scatter_weeks", "min_support", "graph_min_edge_weight"} & full_profile.keys()

    from src.common.spark import ICEBERG_CATALOG, ICEBERG_NAMESPACE

    iceberg_yaml = config_section(root, "storage", "iceberg")
    streaming_yaml = config_section(root, "streaming")
    assert iceberg_yaml["catalog"] == ICEBERG_CATALOG
    assert iceberg_yaml["namespace"] == ICEBERG_NAMESPACE
    assert m3.dlq_topic == str(streaming_yaml["dlq_topic"])
    assert m3.weight_short == streaming_yaml["weight_short"]
    assert m3.weight_long == streaming_yaml["weight_long"]


def test_ranker_config_matches_pipeline_yaml():
    pytest.importorskip("pyspark")
    from src.module4.ranker import RankerConfig

    root = read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml")
    ranker_yaml = config_section(root, "models", "ranker")
    rk = RankerConfig.from_pipeline_yaml()
    assert rk.max_iter == int(ranker_yaml["max_iter"])
    assert rk.reg_param == float(ranker_yaml["reg_param"])
    assert rk.max_train_users == int(ranker_yaml["max_train_users"])
