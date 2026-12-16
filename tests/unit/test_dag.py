from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

import pytest

import src.orchestra_dbt.dag as dag_module
from src.orchestra_dbt.checksum import calculate_checksum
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
from src.orchestra_dbt.sao import calculate_nodes_to_run
from src.orchestra_dbt.target_finder import find_project_dir

# Model checksums of the `raw_code` in `sample_manifest`.
MODEL_A_CHECKSUM = sha256(b"select 'a'").hexdigest()
MODEL_B_CHECKSUM = sha256(b"select 'b'").hexdigest()
MODEL_C_CHECKSUM = sha256(b"select 'c'").hexdigest()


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
        ) == (Freshness.DIRTY, "Snapshot is always dirty.", False)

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
        ) == (Freshness.DIRTY, "State orchestration for this node is disabled.", False)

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
            False,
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
        ) == (Freshness.DIRTY, "Seed not previously seen in state.", False)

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
        ) == (Freshness.CLEAN, "Seed in same state as last run.", False)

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
        ) == (Freshness.DIRTY, "Model not previously seen in state.", False)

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
        ) == (Freshness.DIRTY, "Checksum changed since last run.", True)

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
        ) == (Freshness.CLEAN, "Model in same state as last run.", False)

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
            False,
        )


class TestCodeChangedFlag:
    _STATE = StateApiModel(
        state={
            "a": StateItem(
                last_updated=datetime(2024, 1, 1, tzinfo=UTC),
                checksum="old",
                sources={},
            )
        }
    )

    @pytest.mark.parametrize(
        "resource_type, track_state, external, checksum, expected",
        [
            ("snapshot", True, False, "new", True),  # always dirty, but changed
            ("model", True, True, "new", True),  # external package, no parents
            ("seed", True, False, "new", True),  # seed state orchestration off
            ("snapshot", True, False, "old", False),
            ("model", False, False, "new", False),  # checksum not reliable
        ],
    )
    def test_code_changed(
        self,
        resource_type: str,
        track_state: bool,
        external: bool,
        checksum: str,
        expected: bool,
    ):
        _, _, code_changed = calculate_freshness_on_node(
            asset_external_id="a",
            checksum=checksum,
            state=self._STATE,
            resource_type=resource_type,
            track_state=track_state,
            from_external_package=external,
            depends_on_nodes=[],
            seed_state_orchestration=False,
        )
        assert code_changed is expected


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
                    code_changed=True,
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


def _v1_checksum(raw_code: str) -> str:
    return sha256(raw_code.strip().encode()).hexdigest()


def _model_checksum(raw_code: str) -> str:
    checksum = calculate_checksum("model", "ignored", "m.sql", raw_code)
    assert checksum
    return checksum


class TestFormattingOnlyChanges:
    """ENG-13008: comment and whitespace edits don't rebuild a model, and state
    written with the old `sha256(raw_code.strip())` formula migrates for free."""

    PARENT_SQL = "select id,\n    amount\nfrom {{ source('s', 't') }}\n"
    CHILD_SQL = "select * from {{ ref('parent') }}"
    RECENT = datetime(2099, 1, 1, tzinfo=UTC)

    @classmethod
    def _manifest(cls, parent_sql: str) -> dict:
        def model(name: str, raw_code: str, config: dict, deps: list[str]) -> dict:
            return {
                "resource_type": "model",
                "checksum": {"checksum": "dbt-native"},
                "raw_code": raw_code,
                "config": config,
                "package_name": "proj",
                "original_file_path": f"models/{name}.sql",
                "depends_on": {"nodes": deps},
                "fqn": ["proj", name],
            }

        return {
            "metadata": {"project_name": "proj"},
            "child_map": {},
            "nodes": {
                "model.proj.parent": model("parent", parent_sql, {}, []),
                "model.proj.child": model(
                    "child",
                    cls.CHILD_SQL,
                    {"state": {"lag_tolerance": "1h"}},
                    ["model.proj.parent"],
                ),
            },
        }

    @classmethod
    def _state(cls, parent_checksum: str, child_checksum: str) -> StateApiModel:
        return StateApiModel(
            state={
                "model.proj.parent": StateItem(
                    last_updated=cls.RECENT, checksum=parent_checksum, sources={}
                ),
                "model.proj.child": StateItem(
                    last_updated=cls.RECENT, checksum=child_checksum, sources={}
                ),
            }
        )

    def _dag(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths, parent_sql: str, state
    ) -> dict[str, MaterialisationNode]:
        manifest = self._manifest(parent_sql)
        monkeypatch.setattr(dag_module, "load_json", lambda _: manifest)
        dag = construct_dag(
            SourceFreshness(sources={}),
            state,
            OrchestraDbtSettings(local_run=True),
            **dag_paths,
        )
        calculate_nodes_to_run(dag, selected_fqns=["proj.parent", "proj.child"])
        return {
            k: n for k, n in dag.nodes.items() if isinstance(n, MaterialisationNode)
        }

    @pytest.mark.parametrize(
        "edited",
        [
            "select id,  amount\n\nfrom {{ source('s', 't') }}",
            "-- why\nselect id, /* keep */ amount\nfrom {{ source('s', 't') }}",
            "{# note #}\nselect id,\n    amount\nfrom {{ source('s', 't') }}",
        ],
        ids=["whitespace", "sql-comment", "jinja-comment"],
    )
    def test_formatting_only_edit_is_clean_and_not_a_code_change(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths, edited: str
    ):
        state = self._state(
            _model_checksum(self.PARENT_SQL), _model_checksum(self.CHILD_SQL)
        )
        nodes = self._dag(monkeypatch, dag_paths, edited, state)
        parent = nodes["model.proj.parent"]
        assert parent.freshness == Freshness.CLEAN
        assert parent.reason == "Model in same state as last run."
        assert parent.code_changed is False
        assert parent.stored_checksum_outdated is False
        # The lag_tolerance child isn't forced to rebuild by a formatting edit.
        assert nodes["model.proj.child"].freshness == Freshness.CLEAN

    def test_real_sql_edit_is_dirty_and_rebuilds_lag_tolerance_child(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths
    ):
        state = self._state(
            _model_checksum(self.PARENT_SQL), _model_checksum(self.CHILD_SQL)
        )
        edited = self.PARENT_SQL.replace("amount", "amount * 2")
        nodes = self._dag(monkeypatch, dag_paths, edited, state)
        parent = nodes["model.proj.parent"]
        assert parent.freshness == Freshness.DIRTY
        assert parent.reason == "Checksum changed since last run."
        assert parent.code_changed is True
        assert nodes["model.proj.child"].freshness == Freshness.DIRTY

    def test_old_formula_state_is_clean_and_flagged_for_migration(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths
    ):
        state = self._state(_v1_checksum(self.PARENT_SQL), _v1_checksum(self.CHILD_SQL))
        nodes = self._dag(monkeypatch, dag_paths, self.PARENT_SQL, state)
        parent = nodes["model.proj.parent"]
        assert parent.freshness == Freshness.CLEAN
        assert parent.code_changed is False
        assert parent.stored_checksum_outdated is True
        assert parent.checksum == _model_checksum(self.PARENT_SQL)
        assert "will be migrated" in parent.reason
        # Already-normalised SQL hashes the same under both formulas.
        child = nodes["model.proj.child"]
        assert child.freshness == Freshness.CLEAN
        assert child.stored_checksum_outdated is False

    def test_old_formula_state_with_real_edit_is_dirty(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths
    ):
        state = self._state(_v1_checksum(self.PARENT_SQL), _v1_checksum(self.CHILD_SQL))
        edited = self.PARENT_SQL.replace("amount", "amount * 2")
        parent = self._dag(monkeypatch, dag_paths, edited, state)["model.proj.parent"]
        assert parent.freshness == Freshness.DIRTY
        assert parent.code_changed is True
        assert parent.stored_checksum_outdated is False

    def test_old_formula_state_with_comment_edit_is_dirty_once(
        self, monkeypatch: pytest.MonkeyPatch, dag_paths
    ):
        """Unmigrated state can't tell a comment edit apart: rebuild once, as today."""
        state = self._state(_v1_checksum(self.PARENT_SQL), _v1_checksum(self.CHILD_SQL))
        parent = self._dag(monkeypatch, dag_paths, "-- c\n" + self.PARENT_SQL, state)[
            "model.proj.parent"
        ]
        assert parent.freshness == Freshness.DIRTY
