from datetime import UTC, datetime, timedelta
from typing import Literal, cast

import pytest

from src.orchestra_dbt.build_after import parse_freshness_config
from src.orchestra_dbt.models import (
    Edge,
    Freshness,
    FreshnessConfig,
    MaterialisationNode,
    Node,
    ParsedDag,
    SourceNode,
)
from src.orchestra_dbt.sao import (
    build_dependency_graphs,
    calculate_nodes_to_run,
    should_mark_dirty_from_single_upstream,
)


class TestBuildDependencyGraphs:
    def test_build_dependency_graphs(self):
        assert build_dependency_graphs(
            dag=ParsedDag(
                nodes={
                    "model.a": MaterialisationNode(
                        asset_external_id="model.a",
                        freshness=Freshness.CLEAN,
                        checksum="1",
                        dbt_path="models/model_a.sql",
                        file_path="models/model_a.sql",
                        reason="Node not seen before",
                        sources={},
                        freshness_config=FreshnessConfig(),
                    ),
                    "model.b": MaterialisationNode(
                        asset_external_id="model.b",
                        freshness=Freshness.CLEAN,
                        checksum="2",
                        dbt_path="models/model_b.sql",
                        file_path="models/model_b.sql",
                        reason="Node not seen before",
                        sources={},
                        freshness_config=FreshnessConfig(),
                    ),
                    "model.c": MaterialisationNode(
                        asset_external_id="model.c",
                        freshness=Freshness.CLEAN,
                        checksum="3",
                        dbt_path="models/model_c.sql",
                        file_path="models/model_c.sql",
                        reason="Node not seen before",
                        sources={},
                        freshness_config=FreshnessConfig(),
                    ),
                    "model.d": MaterialisationNode(
                        asset_external_id="model.d",
                        freshness=Freshness.CLEAN,
                        checksum="4",
                        dbt_path="models/model_d.sql",
                        file_path="models/model_d.sql",
                        reason="Node not seen before",
                        sources={},
                        freshness_config=FreshnessConfig(),
                    ),
                },
                edges=[
                    Edge(from_="model.a", to_="model.b"),
                    Edge(from_="model.a", to_="model.c"),
                    Edge(from_="model.b", to_="model.c"),
                    Edge(from_="model.b", to_="model.d"),
                ],
            )
        ) == (
            {
                "model.a": ["model.b", "model.c"],
                "model.b": ["model.c", "model.d"],
            },
            {
                "model.b": ["model.a"],
                "model.c": ["model.a", "model.b"],
                "model.d": ["model.b"],
            },
            {
                "model.a": 0,
                "model.b": 1,
                "model.c": 2,
                "model.d": 1,
            },
        )


class TestShouldMarkDirtyFromSingleUpstream:
    @pytest.mark.parametrize(
        "upstream_id, upstream_node, current_node, expected",
        [
            # Current source has no last updated at.
            (
                "source.test",
                SourceNode(),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    sources={
                        "source.test": datetime.now(UTC),
                    },
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
                (True, None),
            ),
            # Clean Source -> Model no config
            (
                "source.test",
                SourceNode(
                    last_updated=datetime.now(UTC) - timedelta(minutes=10),
                ),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=10),
                    sources={
                        "source.test": datetime.now(UTC) - timedelta(minutes=10),
                    },
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
                (False, "Source source.test has no new data since last run."),
            ),
            # Dirty Source -> Model no config
            (
                "source.test",
                SourceNode(last_updated=datetime.now(UTC)),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=10),
                    sources={
                        "source.test": datetime.now(UTC) - timedelta(minutes=10),
                    },
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
                (
                    True,
                    "Source source.test has new data since last build. No window.",
                ),
            ),
            # Clean Source -> Model with invalid config
            (
                "source.test",
                SourceNode(last_updated=datetime.now(UTC) - timedelta(minutes=10)),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=10),
                    sources={
                        "source.test": datetime.now(UTC) - timedelta(minutes=10),
                    },
                    freshness_config=FreshnessConfig(),
                    reason="Node not seen before",
                ),
                (False, "Source source.test has no new data since last run."),
            ),
            # Dirty Source -> Model should not be built yet
            (
                "source.test",
                SourceNode(last_updated=datetime.now(UTC)),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=10),
                    sources={
                        "source.test": datetime.now(UTC) - timedelta(minutes=10),
                    },
                    freshness_config=FreshnessConfig(
                        sla_seconds=900, inherited_from="model.c"
                    ),
                    reason="Node not seen before",
                ),
                (
                    False,
                    "Model still within freshness config of 15 minutes. Last updated 10 minutes ago. Config inherited from model.c.",
                ),
            ),
            # Dirty Source -> Model should be built again
            (
                "source.test",
                SourceNode(last_updated=datetime.now(UTC)),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=20),
                    sources={
                        "source.test": datetime.now(UTC) - timedelta(minutes=20),
                    },
                    freshness_config=FreshnessConfig(sla_seconds=900),
                    reason="Node not seen before",
                ),
                (
                    True,
                    "Source source.test has new data since last build. Window of 15 minutes has passed.",
                ),
            ),
            # Clean parent Model -> parent updated a while ago
            (
                "model.a",
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=60),
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.b",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=20),
                    sources={},
                    freshness_config=FreshnessConfig(sla_seconds=900),
                    reason="Node not seen before",
                ),
                (False, "Upstream node(s) being reused."),
            ),
            # Clean parent Model -> clean child
            (
                "model.a",
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=20),
                    reason="Same state as before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.b",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=20),
                    reason="Same state as before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                (False, "Upstream node(s) being reused."),
            ),
            # Clean parent Model -> parent updated more recently than the current node
            (
                "model.a",
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=12),
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                MaterialisationNode(
                    asset_external_id="integration_account_id.model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=20),
                    sources={},
                    freshness_config=FreshnessConfig(sla_seconds=900),
                    reason="Node not seen before",
                ),
                (
                    True,
                    "Upstream model.a was built more recently. Window of 15 minutes has passed.",
                ),
            ),
        ],
    )
    def test_should_mark_dirty_from_single_upstream(
        self,
        upstream_id: str,
        upstream_node: Node,
        current_node: MaterialisationNode,
        expected: tuple[bool, str | None],
    ):
        assert (
            should_mark_dirty_from_single_upstream(
                upstream_id=upstream_id,
                upstream_node=upstream_node,
                current_node=current_node,
            )
            == expected
        )


class TestCalculateModelsToRun:
    def test_calculate_nodes_to_run_propagates_dirty(self):
        # Create a simple DAG: source -> model_a -> model_b
        dag = ParsedDag(
            nodes={
                "source.test": SourceNode(
                    last_updated=datetime.now(UTC),
                ),
                "model.a": MaterialisationNode(
                    asset_external_id="model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.b": MaterialisationNode(
                    asset_external_id="model.b",
                    freshness=Freshness.CLEAN,
                    checksum="2",
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(from_="source.test", to_="model.a"),
                Edge(from_="model.a", to_="model.b"),
            ],
        )
        calculate_nodes_to_run(dag=dag)

        # Both models should be dirty now
        assert (
            isinstance(dag.nodes["model.a"], MaterialisationNode)
            and dag.nodes["model.a"].freshness == Freshness.DIRTY
        )
        assert (
            isinstance(dag.nodes["model.b"], MaterialisationNode)
            and dag.nodes["model.b"].freshness == Freshness.DIRTY
        )

    def test_calculate_nodes_to_run_preserves_clean(self):
        dag = ParsedDag(
            nodes={
                "source.test": SourceNode(
                    last_updated=datetime.now(UTC) - timedelta(minutes=10),
                ),
                "model.a": MaterialisationNode(
                    asset_external_id="model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=datetime.now(UTC) - timedelta(minutes=5),
                    sources={
                        "source.test": datetime.now(UTC) - timedelta(minutes=10),
                    },
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[Edge(from_="source.test", to_="model.a")],
        )
        calculate_nodes_to_run(dag=dag)

        # Model should remain clean
        assert (
            isinstance(dag.nodes["model.a"], MaterialisationNode)
            and dag.nodes["model.a"].freshness == Freshness.CLEAN
        )

    @pytest.mark.parametrize(
        "age, expected",
        [
            (timedelta(minutes=59, seconds=59), Freshness.CLEAN),
            (timedelta(minutes=60), Freshness.DIRTY),
        ],
    )
    def test_build_after_window_boundary_unchanged(
        self, age: timedelta, expected: Freshness
    ):
        """build_after count: 60, period: minute behaves as it did in minutes."""
        now = datetime.now(UTC)
        dag = ParsedDag(
            nodes={
                "source.test": SourceNode(last_updated=now),
                "model.a": MaterialisationNode(
                    asset_external_id="model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    freshness_config=parse_freshness_config(
                        {
                            "freshness": {
                                "build_after": {"count": 60, "period": "minute"}
                            }
                        }
                    ),
                    last_updated=now - age,
                    reason="",
                    sources={},
                ),
            },
            edges=[Edge(from_="source.test", to_="model.a")],
        )
        calculate_nodes_to_run(dag=dag)
        assert cast(MaterialisationNode, dag.nodes["model.a"]).freshness == expected

    def test_calculate_nodes_to_run_respects_build_after(self):
        dag = ParsedDag(
            nodes={
                "source.test": SourceNode(
                    last_updated=datetime.now(UTC),
                ),
                "model.a": MaterialisationNode(
                    asset_external_id="model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    freshness_config=FreshnessConfig(sla_seconds=3600),
                    last_updated=datetime.now(UTC) - timedelta(minutes=20),
                    reason="Node not seen before",
                    sources={},
                ),
            },
            edges=[Edge(from_="source.test", to_="model.a")],
        )
        calculate_nodes_to_run(dag=dag)

        # Model should remain clean due to build_after config
        assert (
            isinstance(dag.nodes["model.a"], MaterialisationNode)
            and dag.nodes["model.a"].freshness == Freshness.CLEAN
        )

    @pytest.mark.parametrize(
        "updates_on, result_freshness",
        [("any", Freshness.DIRTY), ("all", Freshness.CLEAN)],
    )
    def test_calculate_nodes_to_run_with_updates_on_any_or_all(
        self, updates_on: Literal["any", "all"], result_freshness: Freshness
    ):
        now = datetime.now(UTC)

        dag = ParsedDag(
            nodes={
                "model.a": MaterialisationNode(
                    asset_external_id="model.a",
                    freshness=Freshness.DIRTY,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    last_updated=now,
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.b": MaterialisationNode(
                    asset_external_id="model.b",
                    freshness=Freshness.CLEAN,
                    checksum="2",
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    last_updated=now - timedelta(hours=2),  # Old, shouldn't trigger
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.c": MaterialisationNode(
                    asset_external_id="model.c",
                    freshness=Freshness.CLEAN,
                    checksum="3",
                    dbt_path="models/model_c.sql",
                    file_path="models/model_c.sql",
                    freshness_config=FreshnessConfig(
                        sla_seconds=1800, updates_on=updates_on
                    ),
                    last_updated=now - timedelta(minutes=45),
                    reason="Node not seen before",
                    sources={},
                ),
            },
            edges=[
                Edge(from_="model.a", to_="model.c"),
                Edge(from_="model.b", to_="model.c"),
            ],
        )

        calculate_nodes_to_run(dag=dag)
        assert (
            isinstance(dag.nodes["model.c"], MaterialisationNode)
            and dag.nodes["model.c"].freshness == result_freshness
        )

    def test_clean_upstream_ran_more_recently_forces_catch_up_without_sla(self):
        """Regression: concurrent pipelines with different selectors.

        A -> B. A source only feeds A. A narrow pipeline (selector: A only) reran A
        alone, so A.last_updated is now newer than B.last_updated even though A's
        source has no new data (A is CLEAN). B has no build_after config. B must
        still rebuild to incorporate A's newer output.
        """
        now = datetime.now(UTC)
        source_ts = now - timedelta(minutes=30)

        dag = ParsedDag(
            nodes={
                "source.test": SourceNode(last_updated=source_ts),
                "model.a": MaterialisationNode(
                    asset_external_id="model.a",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    # A already processed this source and ran recently (narrow pipeline).
                    last_updated=now - timedelta(minutes=10),
                    sources={"source.test": source_ts},
                    reason="Source in same state as last run.",
                    freshness_config=FreshnessConfig(),
                ),
                "model.b": MaterialisationNode(
                    asset_external_id="model.b",
                    freshness=Freshness.CLEAN,
                    checksum="2",
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    # B last ran before A's most recent run.
                    last_updated=now - timedelta(minutes=20),
                    sources={},
                    reason="Node in same state as last run.",
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(from_="source.test", to_="model.a"),
                Edge(from_="model.a", to_="model.b"),
            ],
        )

        calculate_nodes_to_run(dag=dag)

        # A is reused (its source has no new data)...
        assert (
            isinstance(dag.nodes["model.a"], MaterialisationNode)
            and dag.nodes["model.a"].freshness == Freshness.CLEAN
        )
        # ...but B must rebuild to catch up to A's newer output.
        assert (
            isinstance(dag.nodes["model.b"], MaterialisationNode)
            and dag.nodes["model.b"].freshness == Freshness.DIRTY
        )

    def test_calculate_nodes_to_run_sample_1(self):
        now = datetime.now(UTC)

        dag = ParsedDag(
            nodes={
                "source.src_orders": SourceNode(
                    last_updated=now - timedelta(minutes=10),
                ),
                "source.src_customers": SourceNode(
                    last_updated=now,
                ),
                "model.stg_orders": MaterialisationNode(
                    asset_external_id="model.stg_orders",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_stg_orders.sql",
                    file_path="models/model_stg_orders.sql",
                    last_updated=now - timedelta(minutes=9),
                    sources={
                        "source.src_orders": now - timedelta(minutes=10),
                    },
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
                "model.stg_customers": MaterialisationNode(
                    asset_external_id="model.stg_customers",
                    freshness=Freshness.CLEAN,
                    checksum="2",
                    dbt_path="models/model_stg_customers.sql",
                    file_path="models/model_stg_customers.sql",
                    last_updated=now - timedelta(minutes=9),
                    sources={
                        "source.src_customers": now - timedelta(minutes=10),
                    },
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
                "model.int_orders": MaterialisationNode(
                    asset_external_id="model.int_orders",
                    freshness=Freshness.CLEAN,
                    checksum="3",
                    dbt_path="models/model_int_orders.sql",
                    file_path="models/model_int_orders.sql",
                    last_updated=now - timedelta(minutes=8),
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.dim_customers": MaterialisationNode(
                    asset_external_id="model.dim_customers",
                    freshness=Freshness.CLEAN,
                    checksum="4",
                    dbt_path="models/model_dim_customers.sql",
                    file_path="models/model_dim_customers.sql",
                    last_updated=now - timedelta(minutes=8),
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.cust_orders": MaterialisationNode(
                    asset_external_id="model.cust_orders",
                    freshness=Freshness.CLEAN,
                    checksum="5",
                    dbt_path="models/model_cust_orders.sql",
                    file_path="models/model_cust_orders.sql",
                    last_updated=now - timedelta(minutes=7),
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(from_="source.src_orders", to_="model.stg_orders"),
                Edge(from_="source.src_customers", to_="model.stg_customers"),
                Edge(from_="model.stg_orders", to_="model.int_orders"),
                Edge(from_="model.stg_customers", to_="model.dim_customers"),
                Edge(from_="model.int_orders", to_="model.cust_orders"),
                Edge(from_="model.dim_customers", to_="model.cust_orders"),
            ],
        )

        calculate_nodes_to_run(dag=dag)

        # Reused
        assert (
            isinstance(dag.nodes["model.stg_orders"], MaterialisationNode)
            and dag.nodes["model.stg_orders"].freshness == Freshness.CLEAN
        )
        assert (
            isinstance(dag.nodes["model.int_orders"], MaterialisationNode)
            and dag.nodes["model.int_orders"].freshness == Freshness.CLEAN
        )

        # Rebuilt
        assert (
            isinstance(dag.nodes["model.stg_customers"], MaterialisationNode)
            and dag.nodes["model.stg_customers"].freshness == Freshness.DIRTY
        )
        assert (
            isinstance(dag.nodes["model.cust_orders"], MaterialisationNode)
            and dag.nodes["model.cust_orders"].freshness == Freshness.DIRTY
        )
        assert (
            isinstance(dag.nodes["model.dim_customers"], MaterialisationNode)
            and dag.nodes["model.dim_customers"].freshness == Freshness.DIRTY
        )

    def test_calculate_nodes_to_run_sample_2(self):
        now = datetime.now(UTC)

        dag = ParsedDag(
            nodes={
                "source.src_orders": SourceNode(
                    last_updated=now - timedelta(minutes=10),
                ),
                "source.src_customers": SourceNode(
                    last_updated=now - timedelta(minutes=5),
                ),
                "model.stg_orders": MaterialisationNode(
                    asset_external_id="model.stg_orders",
                    freshness=Freshness.CLEAN,
                    checksum="1",
                    dbt_path="models/model_stg_orders.sql",
                    file_path="models/model_stg_orders.sql",
                    last_updated=now - timedelta(minutes=4),
                    sources={
                        "source.src_orders": now - timedelta(minutes=10),
                    },
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
                "model.stg_customers": MaterialisationNode(
                    asset_external_id="model.stg_customers",
                    freshness=Freshness.CLEAN,
                    checksum="2",
                    dbt_path="models/model_stg_customers.sql",
                    file_path="models/model_stg_customers.sql",
                    last_updated=now - timedelta(minutes=4),
                    freshness_config=FreshnessConfig(sla_seconds=420),
                    sources={
                        "source.src_customers": now - timedelta(minutes=6),
                    },
                    reason="Node not seen before",
                ),
                "model.int_orders": MaterialisationNode(
                    asset_external_id="model.int_orders",
                    freshness=Freshness.CLEAN,
                    checksum="3",
                    dbt_path="models/model_int_orders.sql",
                    file_path="models/model_int_orders.sql",
                    last_updated=now - timedelta(minutes=3),
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.dim_customers": MaterialisationNode(
                    asset_external_id="model.dim_customers",
                    freshness=Freshness.CLEAN,
                    checksum="4",
                    dbt_path="models/model_dim_customers.sql",
                    file_path="models/model_dim_customers.sql",
                    last_updated=now - timedelta(minutes=3),
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.cust_orders": MaterialisationNode(
                    asset_external_id="model.cust_orders",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_cust_orders.sql",
                    file_path="models/model_cust_orders.sql",
                    checksum="5",
                    last_updated=now - timedelta(minutes=2),
                    freshness_config=FreshnessConfig(sla_seconds=420, updates_on="all"),
                    reason="Node not seen before",
                    sources={},
                ),
            },
            edges=[
                Edge(from_="source.src_orders", to_="model.stg_orders"),
                Edge(from_="source.src_customers", to_="model.stg_customers"),
                Edge(from_="model.stg_orders", to_="model.int_orders"),
                Edge(from_="model.stg_customers", to_="model.dim_customers"),
                Edge(from_="model.int_orders", to_="model.cust_orders"),
                Edge(from_="model.dim_customers", to_="model.cust_orders"),
            ],
        )

        calculate_nodes_to_run(dag=dag)

        # All reused
        assert (
            isinstance(dag.nodes["model.stg_orders"], MaterialisationNode)
            and dag.nodes["model.stg_orders"].freshness == Freshness.CLEAN
        )
        assert (
            isinstance(dag.nodes["model.int_orders"], MaterialisationNode)
            and dag.nodes["model.int_orders"].freshness == Freshness.CLEAN
        )
        assert (
            isinstance(dag.nodes["model.stg_customers"], MaterialisationNode)
            and dag.nodes["model.stg_customers"].freshness == Freshness.CLEAN
        )
        assert (
            isinstance(dag.nodes["model.cust_orders"], MaterialisationNode)
            and dag.nodes["model.cust_orders"].freshness == Freshness.CLEAN
        )
        assert (
            isinstance(dag.nodes["model.dim_customers"], MaterialisationNode)
            and dag.nodes["model.dim_customers"].freshness == Freshness.CLEAN
        )


class TestCodeChangeBypass:
    @staticmethod
    def _dag(bypass: bool = True) -> ParsedDag:
        """parent (code changed) -> child -> grandchild, both inside a 1h window."""
        recent = datetime.now(UTC) - timedelta(minutes=5)

        def node(name: str, freshness: Freshness, **kwargs) -> MaterialisationNode:
            return MaterialisationNode(
                asset_external_id=name,
                freshness=freshness,
                checksum="1",
                dbt_path=f"{name}.sql",
                file_path=f"{name}.sql",
                last_updated=recent,
                reason="",
                sources={},
                fqn=f"proj.{name}",
                **kwargs,
            )

        window = FreshnessConfig(
            sla_seconds=3600, bypass_on_upstream_code_change=bypass
        )
        return ParsedDag(
            nodes={
                "parent": node(
                    "parent",
                    Freshness.DIRTY,
                    code_changed=True,
                    freshness_config=FreshnessConfig(),
                ),
                "child": node("child", Freshness.CLEAN, freshness_config=window),
                "grandchild": node(
                    "grandchild", Freshness.CLEAN, freshness_config=window
                ),
            },
            edges=[
                Edge(from_="parent", to_="child"),
                Edge(from_="child", to_="grandchild"),
            ],
        )

    @pytest.mark.parametrize(
        "bypass, selected, child",
        [
            (True, ["proj.parent", "proj.child"], Freshness.DIRTY),
            (True, None, Freshness.CLEAN),  # selection unknown: no bypass
            (True, ["proj.child"], Freshness.CLEAN),  # parent not rebuilt this run
            # Same file path in another package doesn't count as selecting the parent.
            (True, ["other_pkg.parent", "proj.child"], Freshness.CLEAN),
            (False, ["proj.parent", "proj.child"], Freshness.CLEAN),  # build_after
        ],
    )
    def test_bypass(self, bypass: bool, selected: list[str] | None, child: Freshness):
        dag = self._dag(bypass)
        calculate_nodes_to_run(dag, selected)
        nodes = {k: cast(MaterialisationNode, n) for k, n in dag.nodes.items()}
        assert nodes["child"].freshness == child
        assert nodes["grandchild"].freshness == Freshness.CLEAN  # direct children only

    def test_no_bypass_when_command_does_not_rebuild(self):
        dag = self._dag()
        calculate_nodes_to_run(dag, ["proj.parent", "proj.child"], rebuilt_prefixes=())
        assert cast(MaterialisationNode, dag.nodes["child"]).freshness == (
            Freshness.CLEAN
        )

    def test_bypass_overrides_require_fresh_data_from_all(self):
        dag = self._dag()
        recent = datetime.now(UTC) - timedelta(minutes=5)
        dag.nodes["stale"] = MaterialisationNode(
            asset_external_id="stale",
            freshness=Freshness.CLEAN,
            checksum="1",
            dbt_path="stale.sql",
            file_path="stale.sql",
            last_updated=recent - timedelta(days=1),
            reason="",
            sources={},
            fqn="proj.stale",
            freshness_config=FreshnessConfig(),
        )
        dag.edges.append(Edge(from_="stale", to_="child"))
        child = cast(MaterialisationNode, dag.nodes["child"])
        child.freshness_config.updates_on = "all"
        calculate_nodes_to_run(dag, ["proj.parent", "proj.child", "proj.stale"])
        assert child.freshness == Freshness.DIRTY

    def test_no_bypass_for_parent_type_the_command_does_not_build(self):
        dag = self._dag()  # node ids have no "model." prefix, like a seed under `run`
        calculate_nodes_to_run(
            dag, ["proj.parent", "proj.child"], rebuilt_prefixes=("model.",)
        )
        assert cast(MaterialisationNode, dag.nodes["child"]).freshness == (
            Freshness.CLEAN
        )


class TestInheritedWindowClock:
    """ENG-15216: an inherited window is counted from the child's last build, so a
    parent built a few seconds before its child doesn't drift a run ahead."""

    @staticmethod
    def _dag(child_age: timedelta, chain: bool = False) -> ParsedDag:
        now = datetime.now(UTC)

        def node(name: str, age: timedelta, **config) -> MaterialisationNode:
            return MaterialisationNode(
                asset_external_id=name,
                freshness=Freshness.CLEAN,
                checksum="1",
                dbt_path=f"{name}.sql",
                file_path=f"{name}.sql",
                last_updated=now - age,
                reason="",
                sources={"source.raw": now - timedelta(days=1)},
                freshness_config=FreshnessConfig(sla_seconds=5400, **config),
            )

        parent_age = child_age + timedelta(seconds=5)  # built just before the child
        nodes: dict = {
            "source.raw": SourceNode(last_updated=now),  # always new data
            "child": node("child", child_age),
            "parent": node(
                "parent", parent_age, clock_from="child", inherited_from="child"
            ),
        }
        edges = [
            Edge(from_="source.raw", to_="parent"),
            Edge(from_="parent", to_="child"),
        ]
        if chain:
            nodes["grandparent"] = node(
                "grandparent",
                parent_age + timedelta(seconds=5),
                clock_from="parent",
                inherited_from="parent",
            )
            edges = [
                Edge(from_="source.raw", to_="grandparent"),
                Edge(from_="grandparent", to_="parent"),
                Edge(from_="parent", to_="child"),
            ]
        return ParsedDag(nodes=nodes, edges=edges)

    @pytest.mark.parametrize("chain", [False, True])
    @pytest.mark.parametrize(
        "child_age, expected",
        [
            # Child at 89m57s, parent(s) a few seconds past 90m: all held together.
            (timedelta(minutes=89, seconds=57), Freshness.CLEAN),
            # Next run, all past the window: all rebuild together.
            (timedelta(minutes=104, seconds=57), Freshness.DIRTY),
        ],
    )
    def test_parent_and_child_cross_the_window_together(
        self, child_age: timedelta, expected: Freshness, chain: bool
    ):
        dag = self._dag(child_age, chain)
        calculate_nodes_to_run(dag)
        freshness = {
            k: cast(MaterialisationNode, n).freshness
            for k, n in dag.nodes.items()
            if isinstance(n, MaterialisationNode)
        }
        assert set(freshness.values()) == {expected}, freshness

    def test_reason_names_the_child_the_window_is_counted_from(self):
        dag = self._dag(timedelta(minutes=89, seconds=57), chain=True)
        calculate_nodes_to_run(dag)
        reason = cast(MaterialisationNode, dag.nodes["grandparent"]).reason
        assert "Window counted from child's last build." in reason


class TestRebuildReasons:
    def test_code_change_bypass_names_the_parent(self):
        dag = TestCodeChangeBypass._dag()
        calculate_nodes_to_run(dag, ["proj.parent", "proj.child"])
        assert cast(MaterialisationNode, dag.nodes["child"]).reason == (
            "Parent parent's code changed; rebuilding inside the window."
        )

    def test_upstream_rebuilt_reason_is_stored_on_dirty_node(self):
        dag = TestCodeChangeBypass._dag(bypass=False)
        child = cast(MaterialisationNode, dag.nodes["child"])
        child.freshness_config.sla_seconds = None
        calculate_nodes_to_run(dag, ["proj.parent", "proj.child"])
        assert child.freshness == Freshness.DIRTY
        assert child.reason == "Upstream parent is being rebuilt. No window."
