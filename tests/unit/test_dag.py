from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

import pytest

import src.orchestra_dbt.dag as dag_module
from src.orchestra_dbt.config import OrchestraDbtSettings
from src.orchestra_dbt.dag import calculate_freshness_on_node, construct_dag
from src.orchestra_dbt.models import (
    Edge,
    Freshness,
    FreshnessConfig,
    MaterialisationNode,
    ParsedDag,
    SourceFreshness,
    SourceNode,
    StateApiModel,
    StateItem,
)
from src.orchestra_dbt.target_finder import find_project_dir

# Model checksums of the `raw_code` in `sample_manifest`.
MODEL_A_CHECKSUM = sha256(b"select 'a'").hexdigest()
MODEL_B_CHECKSUM = sha256(b"select 'b'").hexdigest()
MODEL_C_CHECKSUM = sha256(b"select 'c'").hexdigest()


@pytest.fixture(autouse=True)
def dbt_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the engine: CI also runs these unit tests with dbt v2 installed."""
    monkeypatch.setattr(dag_module, "is_dbt_v2", lambda: False)


class TestCalculateFreshnessOnNode:
    def test_calculate_freshness_on_node_snapshot(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.snapshot.a.b",
            checksum="123",
            state=StateApiModel(state={}),
            resource_type="snapshot",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        ) == (Freshness.DIRTY, "Snapshot is always dirty.")

    def test_calculate_freshness_on_node_not_tracking_state(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.seed.a.b",
            checksum="123",
            state=StateApiModel(state={}),
            resource_type="seed",
            track_state=False,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        ) == (Freshness.DIRTY, "State orchestration for this node is disabled.")

    def test_calculate_freshness_on_node_seed_disabled(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.seed.a.b",
            checksum="123",
            state=StateApiModel(state={}),
            resource_type="seed",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        ) == (
            Freshness.DIRTY,
            "State orchestration for seeds currently disabled.",
        )

    def test_calculate_freshness_on_node_seed_enabled_not_in_state(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.seed.a.b",
            checksum="123",
            state=StateApiModel(state={}),
            resource_type="seed",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=True,
        ) == (Freshness.DIRTY, "Seed not previously seen in state.")

    def test_calculate_freshness_on_node_seed_enabled_clean(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.seed.a.b",
            checksum="123",
            state=StateApiModel(
                state={
                    "test.seed.a.b": StateItem(
                        last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                        checksum="123",
                        sources={},
                    ),
                }
            ),
            resource_type="seed",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=True,
        ) == (Freshness.CLEAN, "Seed in same state as last run.")

    def test_calculate_freshness_on_node_not_in_state(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.model.a.b",
            checksum="123",
            state=StateApiModel(state={}),
            resource_type="model",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        ) == (Freshness.DIRTY, "Model not previously seen in state.")

    def test_calculate_freshness_on_node_checksum_changed(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.model.a.b",
            checksum="123",
            state=StateApiModel(
                state={
                    "test.model.a.b": StateItem(
                        last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                        checksum="456",
                        sources={},
                    )
                }
            ),
            resource_type="model",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        ) == (Freshness.DIRTY, "Checksum changed since last run.")

    def test_calculate_freshness_on_node_checksum_matches(self):
        assert calculate_freshness_on_node(
            asset_external_id="test.model.a.b",
            checksum="123",
            state=StateApiModel(
                state={
                    "test.model.a.b": StateItem(
                        last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                        checksum="123",
                        sources={},
                    ),
                }
            ),
            resource_type="model",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        ) == (Freshness.CLEAN, "Model in same state as last run.")

    def test_calculate_freshness_on_model_from_external_package_without_dependencies(
        self,
    ):
        assert calculate_freshness_on_node(
            asset_external_id="test.model.a.b",
            checksum="123",
            state=StateApiModel(
                state={
                    "test.model.a.b": StateItem(
                        last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                        checksum="123",
                        sources={},
                    ),
                }
            ),
            resource_type="model",
            track_state=True,
            from_external_package=True,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        ) == (
            Freshness.DIRTY,
            "Model from external package without parent dependencies - skipping state orchestration.",
        )


class TestConstructDag:
    def test_construct_dag_with_sources(
        self, monkeypatch: pytest.MonkeyPatch, sample_manifest: dict, dag_paths
    ) -> None:
        monkeypatch.setattr(dag_module, "load_json", lambda _: sample_manifest)
        settings = OrchestraDbtSettings(
            integration_account_id="integration_account_id",
            local_run=False,
        )

        source_freshness = SourceFreshness(
            sources={
                "source.test_db.test_schema.test_table": datetime(
                    2024, 1, 3, 12, 0, 0, tzinfo=UTC
                ),
            }
        )
        state = StateApiModel(
            state={
                "integration_account_id.model.test_project.model_a": StateItem(
                    last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum=MODEL_A_CHECKSUM,
                    sources={
                        "source.test_db.test_schema.test_table": datetime(
                            2024, 1, 3, 12, 0, 0, tzinfo=UTC
                        ),
                    },
                ),
                "integration_account_id.model.test_project.model_c": StateItem(
                    last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum="123",
                    sources={},
                ),
                "other_integration_account_id.model.test_project.model_a": StateItem(
                    last_updated=datetime(2023, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum="other_checksum",
                    sources={},
                ),
            }
        )

        assert construct_dag(
            source_freshness, state, settings, **dag_paths
        ) == ParsedDag(
            nodes={
                "source.test_db.test_schema.test_table": SourceNode(
                    last_updated=datetime(2024, 1, 3, 12, 0, 0, tzinfo=UTC),
                ),
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="integration_account_id.model.test_project.model_a",
                    freshness=Freshness.CLEAN,
                    last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum=MODEL_A_CHECKSUM,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    sources={
                        "source.test_db.test_schema.test_table": datetime(
                            2024, 1, 3, 12, 0, 0, tzinfo=UTC
                        ),
                    },
                    reason="Model in same state as last run.",
                    freshness_config=FreshnessConfig(),
                ),
                "model.test_project_2.model_b": MaterialisationNode(
                    asset_external_id="integration_account_id.model.test_project_2.model_b",
                    freshness=Freshness.DIRTY,
                    checksum=MODEL_B_CHECKSUM,
                    dbt_path="models/model_b.sql",
                    file_path="dbt_packages/test_project_2/models/model_b.sql",
                    reason="Model not previously seen in state.",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.test_project.model_c": MaterialisationNode(
                    asset_external_id="integration_account_id.model.test_project.model_c",
                    freshness=Freshness.DIRTY,
                    last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum=MODEL_C_CHECKSUM,
                    dbt_path="models/model_c.sql",
                    file_path="models/model_c.sql",
                    reason="Checksum changed since last run.",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(
                    from_="source.test_db.test_schema.test_table",
                    to_="model.test_project.model_a",
                ),
                Edge(
                    from_="model.test_project.model_a",
                    to_="model.test_project_2.model_b",
                ),
            ],
        )

    def test_construct_dag_dirty_model(
        self, monkeypatch: pytest.MonkeyPatch, sample_manifest: dict, dag_paths
    ) -> None:
        monkeypatch.setattr(dag_module, "load_json", lambda _: sample_manifest)

        source_freshness = SourceFreshness(
            sources={
                "source.test_db.test_schema.test_table": datetime(
                    2024, 1, 3, 12, 0, 0, tzinfo=UTC
                ),
            }
        )
        state = StateApiModel(
            state={
                "model.test_project.model_a": StateItem(
                    last_updated=datetime(2024, 1, 2, 12, 0, 0, tzinfo=UTC),
                    checksum="old_checksum",  # Different from manifest
                    sources={
                        "source.test_db.test_schema.test_table": datetime(
                            2024, 1, 3, 12, 0, 0, tzinfo=UTC
                        ),
                    },
                )
            }
        )

        dag = construct_dag(
            source_freshness, state, OrchestraDbtSettings(), **dag_paths
        )

        assert "model.test_project.model_a" in dag.nodes
        # Model should be DIRTY since checksum doesn't match
        assert isinstance(dag.nodes["model.test_project.model_a"], MaterialisationNode)
        assert dag.nodes["model.test_project.model_a"].freshness == Freshness.DIRTY

    def test_construct_dag_seed_state_disabled(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths
    ) -> None:
        manifest = {
            "metadata": {"project_name": "test_project"},
            "nodes": {
                "seed.test_project.my_seed": {
                    "resource_type": "seed",
                    "checksum": {"checksum": "abc"},
                    "raw_code": "",
                    "config": {},
                    "package_name": "test_project",
                    "original_file_path": "seeds/my_seed.csv",
                    "relation_name": "my_seed",
                    "depends_on": {"nodes": []},
                },
            },
            "child_map": {},
        }
        monkeypatch.setattr(dag_module, "load_json", lambda _: manifest)
        monkeypatch.setattr(dag_module, "calculate_checksum", lambda *a, **k: "stable")
        settings = OrchestraDbtSettings(
            integration_account_id="acct",
            seed_state_orchestration=False,
        )

        dag = construct_dag(
            SourceFreshness(sources={}), StateApiModel(state={}), settings, **dag_paths
        )
        node = dag.nodes["seed.test_project.my_seed"]
        assert isinstance(node, MaterialisationNode)
        assert node.freshness == Freshness.DIRTY
        assert node.reason == "State orchestration for seeds currently disabled."

    def test_construct_dag_seed_state_enabled(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths
    ) -> None:
        manifest = {
            "metadata": {"project_name": "test_project"},
            "nodes": {
                "seed.test_project.my_seed": {
                    "resource_type": "seed",
                    "checksum": {"checksum": "abc"},
                    "raw_code": "",
                    "config": {},
                    "package_name": "test_project",
                    "original_file_path": "seeds/my_seed.csv",
                    "relation_name": "my_seed",
                    "depends_on": {"nodes": []},
                },
            },
            "child_map": {},
        }
        monkeypatch.setattr(dag_module, "load_json", lambda _: manifest)
        monkeypatch.setattr(dag_module, "calculate_checksum", lambda *a, **k: "stable")
        settings = OrchestraDbtSettings(
            integration_account_id="acct",
            seed_state_orchestration=True,
            local_run=False,
        )
        asset_id = "acct.my_seed"
        state = StateApiModel(
            state={
                asset_id: StateItem(
                    last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum="stable",
                    sources={},
                ),
            }
        )

        dag = construct_dag(SourceFreshness(sources={}), state, settings, **dag_paths)
        node = dag.nodes["seed.test_project.my_seed"]
        assert isinstance(node, MaterialisationNode)
        assert node.freshness == Freshness.CLEAN
        assert node.reason == "Seed in same state as last run."

    def test_construct_dag_reads_seed_under_project_dir(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ) -> None:
        """`orc dbt build --project-dir proj` from the parent: the manifest's
        `original_file_path` is project-relative, so the seed is read under `proj`."""
        seed_content = b"id\n1\n"
        seed_digest = sha256(seed_content).hexdigest()
        (tmp_path / "proj" / "seeds").mkdir(parents=True)
        (tmp_path / "proj" / "seeds" / "my_seed.csv").write_bytes(seed_content)
        monkeypatch.chdir(tmp_path)

        manifest = {
            "metadata": {"project_name": "test_project"},
            "nodes": {
                "seed.test_project.my_seed": {
                    "resource_type": "seed",
                    "checksum": {"checksum": "abc"},
                    "raw_code": "",
                    "config": {},
                    "package_name": "test_project",
                    "original_file_path": "seeds/my_seed.csv",
                    "relation_name": "my_seed",
                    "depends_on": {"nodes": []},
                },
            },
            "child_map": {},
        }
        monkeypatch.setattr(dag_module, "load_json", lambda _: manifest)
        settings = OrchestraDbtSettings(
            integration_account_id="acct",
            seed_state_orchestration=True,
            local_run=False,
        )
        state = StateApiModel(
            state={
                "acct.my_seed": StateItem(
                    last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum=seed_digest,
                    sources={},
                ),
            }
        )

        project_dir = find_project_dir(["build", "--project-dir", "proj"])
        node = construct_dag(
            SourceFreshness(sources={}),
            state,
            settings,
            project_dir=project_dir,
            target_dir=project_dir / "target",
            packages_install_path=Path("dbt_packages"),
        ).nodes["seed.test_project.my_seed"]
        assert isinstance(node, MaterialisationNode)
        assert node.checksum == seed_digest
        assert node.freshness == Freshness.CLEAN

    def test_construct_dag_reads_package_seed_under_packages_install_path(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ) -> None:
        """A package installed under a custom `packages-install-path` is read from
        there, and its `file_path` points there so patching can match it."""
        seed_content = b"id\n1\n"
        seed_digest = sha256(seed_content).hexdigest()
        seed_dir = tmp_path / "vendor" / "my_package" / "seeds"
        seed_dir.mkdir(parents=True)
        (seed_dir / "pkg_seed.csv").write_bytes(seed_content)

        manifest = {
            "metadata": {"project_name": "test_project"},
            "nodes": {
                "seed.my_package.pkg_seed": {
                    "resource_type": "seed",
                    "checksum": {"checksum": "abc"},
                    "raw_code": "",
                    "config": {},
                    "package_name": "my_package",
                    "original_file_path": "seeds/pkg_seed.csv",
                    "relation_name": "pkg_seed",
                    "depends_on": {"nodes": []},
                },
            },
            "child_map": {},
        }
        monkeypatch.setattr(dag_module, "load_json", lambda _: manifest)
        settings = OrchestraDbtSettings(
            integration_account_id="acct",
            seed_state_orchestration=True,
            local_run=False,
        )

        node = construct_dag(
            SourceFreshness(sources={}),
            StateApiModel(state={}),
            settings,
            project_dir=tmp_path,
            target_dir=tmp_path / "target",
            packages_install_path=Path("vendor"),
        ).nodes["seed.my_package.pkg_seed"]
        assert isinstance(node, MaterialisationNode)
        assert node.checksum == seed_digest
        assert node.file_path == "vendor/my_package/seeds/pkg_seed.csv"

    def test_construct_dag_skips_function_dependency(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths
    ) -> None:
        manifest = {
            "metadata": {"project_name": "test_project"},
            "nodes": {
                "model.test_project.my_model": {
                    "resource_type": "model",
                    "checksum": {"checksum": "abc123"},
                    "raw_code": "",
                    "config": {},
                    "package_name": "test_project",
                    "original_file_path": "models/my_model.sql",
                    "relation_name": "my_model",
                    "depends_on": {
                        "nodes": [
                            "source.test_db.raw.events",
                            "function.test_project.is_positive_int",
                        ],
                    },
                },
            },
            "child_map": {
                "source.test_db.raw.events": ["model.test_project.my_model"],
            },
        }
        monkeypatch.setattr(dag_module, "load_json", lambda _: manifest)
        monkeypatch.setattr(dag_module, "calculate_checksum", lambda *a, **k: "stable")
        settings = OrchestraDbtSettings(
            integration_account_id="acct",
            local_run=False,
        )

        dag = construct_dag(
            SourceFreshness(sources={}), StateApiModel(state={}), settings, **dag_paths
        )

        edge_froms = [e.from_ for e in dag.edges]
        assert "source.test_db.raw.events" in edge_froms
        assert "function.test_project.is_positive_int" not in edge_froms
        # relation_name is what the existence check keys on; ephemeral nodes have none
        node = dag.nodes["model.test_project.my_model"]
        assert isinstance(node, MaterialisationNode)
        assert node.relation_name == "my_model"


def _state_item(checksum: str) -> StateItem:
    return StateItem(
        last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
        checksum=checksum,
        sources={},
    )


class TestChecksumMigration:
    """Stored v1-formula checksums migrate to dbt v2's native checksum without a
    rebuild (ENG-12692)."""

    def test_legacy_checksum_match_is_clean(self):
        freshness, reason = calculate_freshness_on_node(
            asset_external_id="m",
            checksum="native",
            state=StateApiModel(state={"m": _state_item("v1")}),
            resource_type="model",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            legacy_checksums=["v1"],
        )
        assert freshness == Freshness.CLEAN
        assert "migrated" in reason

    def test_no_legacy_match_is_dirty(self):
        assert calculate_freshness_on_node(
            asset_external_id="m",
            checksum="native",
            state=StateApiModel(state={"m": _state_item("edited")}),
            resource_type="model",
            track_state=True,
            from_external_package=False,
            depends_on_nodes=[],
            legacy_checksums=["v1"],
        ) == (Freshness.DIRTY, "Checksum changed since last run.")

    def test_v1_state_is_clean_on_first_v2_run_and_flagged_for_migration(
        self, monkeypatch: pytest.MonkeyPatch, sample_manifest: dict, dag_paths
    ) -> None:
        monkeypatch.setattr(dag_module, "is_dbt_v2", lambda: True)
        monkeypatch.setattr(dag_module, "load_json", lambda _: sample_manifest)
        state = StateApiModel(
            state={
                "model.test_project.model_a": _state_item(MODEL_A_CHECKSUM),
                "model.test_project.model_c": _state_item(MODEL_C_CHECKSUM),
            }
        )

        dag = construct_dag(
            SourceFreshness(sources={}), state, OrchestraDbtSettings(), **dag_paths
        )

        for node_id, native in (
            ("model.test_project.model_a", "def456"),
            ("model.test_project.model_c", "456"),
        ):
            node = dag.nodes[node_id]
            assert isinstance(node, MaterialisationNode)
            assert node.freshness == Freshness.CLEAN
            assert node.checksum == native
            assert node.stored_checksum_outdated

    def test_edited_model_with_v1_state_is_dirty_on_v2(
        self, monkeypatch: pytest.MonkeyPatch, sample_manifest: dict, dag_paths
    ) -> None:
        monkeypatch.setattr(dag_module, "is_dbt_v2", lambda: True)
        monkeypatch.setattr(dag_module, "load_json", lambda _: sample_manifest)
        state = StateApiModel(
            state={
                "model.test_project.model_a": _state_item(
                    sha256(b"select 'old a'").hexdigest()
                )
            }
        )

        node = construct_dag(
            SourceFreshness(sources={}), state, OrchestraDbtSettings(), **dag_paths
        ).nodes["model.test_project.model_a"]

        assert isinstance(node, MaterialisationNode)
        assert node.freshness == Freshness.DIRTY
        assert node.reason == "Checksum changed since last run."
        assert not node.stored_checksum_outdated

    def test_native_state_on_v2_is_clean_without_migration(
        self, monkeypatch: pytest.MonkeyPatch, sample_manifest: dict, dag_paths
    ) -> None:
        monkeypatch.setattr(dag_module, "is_dbt_v2", lambda: True)
        monkeypatch.setattr(dag_module, "load_json", lambda _: sample_manifest)
        state = StateApiModel(
            state={"model.test_project.model_a": _state_item("def456")}
        )

        node = construct_dag(
            SourceFreshness(sources={}), state, OrchestraDbtSettings(), **dag_paths
        ).nodes["model.test_project.model_a"]

        assert isinstance(node, MaterialisationNode)
        assert node.freshness == Freshness.CLEAN
        assert node.reason == "Model in same state as last run."
        assert not node.stored_checksum_outdated

    def test_dbt_v1_keeps_v1_formula_and_ignores_node_checksum(
        self, monkeypatch: pytest.MonkeyPatch, sample_manifest: dict, dag_paths
    ) -> None:
        monkeypatch.setattr(dag_module, "load_json", lambda _: sample_manifest)
        state = StateApiModel(
            state={
                "model.test_project.model_a": _state_item(MODEL_A_CHECKSUM),
                # dbt's own node checksum is no legacy formula on 1.x.
                "model.test_project.model_c": _state_item("456"),
            }
        )

        dag = construct_dag(
            SourceFreshness(sources={}), state, OrchestraDbtSettings(), **dag_paths
        )

        model_a = dag.nodes["model.test_project.model_a"]
        model_c = dag.nodes["model.test_project.model_c"]
        assert isinstance(model_a, MaterialisationNode)
        assert isinstance(model_c, MaterialisationNode)
        assert (model_a.freshness, model_a.checksum) == (
            Freshness.CLEAN,
            MODEL_A_CHECKSUM,
        )
        assert model_a.reason == "Model in same state as last run."
        assert model_c.freshness == Freshness.DIRTY
        assert not model_a.stored_checksum_outdated
        assert not model_c.stored_checksum_outdated
