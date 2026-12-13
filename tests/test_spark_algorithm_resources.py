"""Backend cache ownership is independent of SQL DataFrame cache ownership."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from src.common.spark import algorithm_stage


class RDDMap(dict):
    def size(self):
        return len(self)


def runtime():
    existing = Mock()
    registry = {1: existing}
    heap = SimpleNamespace(maxMemory=lambda: 2048 * 1048576, totalMemory=lambda: 200 * 1048576,
                           freeMemory=lambda: 100 * 1048576)
    context = SimpleNamespace(getPersistentRDDs=lambda: RDDMap(registry))
    spark = SimpleNamespace(sparkContext=SimpleNamespace(_jsc=context),
                            _jvm=SimpleNamespace(java=SimpleNamespace(lang=SimpleNamespace(
                                Runtime=SimpleNamespace(getRuntime=lambda: heap)))))
    return spark, existing, registry


def test_algorithm_releases_only_new_backend_rdds_and_reports_memory(capsys):
    spark, existing, registry = runtime()
    owned = Mock()
    owned.unpersist.side_effect = lambda blocking: registry.pop(2)
    with algorithm_stage(spark, "fixture"):
        registry[2] = owned
    existing.unpersist.assert_not_called()
    owned.unpersist.assert_called_once_with(True)
    assert set(registry) == {1}
    output = capsys.readouterr().out
    assert "driver_heap_max_mib=2048" in output
    assert "backend_caches_released=1" in output


def test_algorithm_preserves_primary_exception_if_gateway_cleanup_also_fails(capsys):
    spark, _, registry = runtime()
    owned = Mock()
    owned.unpersist.side_effect = RuntimeError("gateway gone")
    primary = ValueError("algorithm failed")
    with pytest.raises(ValueError) as caught:
        with algorithm_stage(spark, "fixture"):
            registry[2] = owned
            raise primary
    assert caught.value is primary
    assert "[CLEANUP] fixture: RuntimeError: gateway gone" in capsys.readouterr().out
