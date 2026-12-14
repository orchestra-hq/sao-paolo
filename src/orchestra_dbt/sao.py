from collections import defaultdict, deque
from datetime import datetime
from typing import cast

from .models import (
    Freshness,
    MaterialisationNode,
    Node,
    NodeType,
    ParsedDag,
    SourceNode,
)


def build_dependency_graphs(
    dag: ParsedDag,
) -> tuple[dict[str, list[str]], dict[str, list[str]], dict[str, int]]:
    """
    Build dependency graph structures from DAG edges.

    Returns:
        - children: parent -> list of children (for topological sorting)
        - parents: child -> list of parents (to know upstream dependencies)
        - in_degree: node -> number of upstream dependencies
    """
    children: dict[str, list[str]] = defaultdict(list)
    parents: dict[str, list[str]] = defaultdict(list)
    in_degree: dict[str, int] = defaultdict(int)

    for edge in dag.edges:
        parent, child = edge.from_, edge.to_
        children[parent].append(child)
        parents[child].append(parent)
        in_degree[child] += 1

    # Initialize in_degree for all nodes (nodes with no dependencies will have 0)
    for node_id in dag.nodes:
        if node_id not in in_degree:
            in_degree[node_id] = 0

    return children, parents, in_degree


def window_start(
    node: MaterialisationNode, dag: ParsedDag
) -> tuple[datetime | None, str | None]:
    """When the node's window started, and the child it was counted from: the last
    build of the child it takes its window from (following the chain), else its
    own last build (with no child)."""
    clock_node, clock_id, seen = node, None, set()
    while (
        clock_node.freshness_config.clock_from
        and clock_node.freshness_config.clock_from not in seen
    ):
        child_id = clock_node.freshness_config.clock_from
        seen.add(child_id)
        child = dag.nodes.get(child_id)
        if not isinstance(child, MaterialisationNode) or child.last_updated is None:
            break
        clock_node, clock_id = child, child_id
    if clock_id is None:
        return node.last_updated, None
    return clock_node.last_updated, clock_id


def should_mark_dirty_from_single_upstream(
    upstream_id: str,
    upstream_node: Node,
    current_node: MaterialisationNode,
    window_started: datetime | None = None,
    window_from: str | None = None,
) -> tuple[bool, str | None]:
    if not current_node.last_updated:
        # This scenario should not occur as the node will be dirty already.
        # But helps with typing.
        return True, None

    reason = None
    dirty_reason = f"Upstream {upstream_id} is being rebuilt."

    match upstream_node.node_type:
        case NodeType.SOURCE:
            source_node: SourceNode = cast(SourceNode, upstream_node)
            dirty_reason = f"Source {upstream_id} has new data since last build."
            if upstream_id not in current_node.sources:
                upstream_freshness = Freshness.DIRTY
                dirty_reason = f"Source {upstream_id} wasn't in the last build."
            else:
                if not source_node.last_updated:
                    upstream_freshness = Freshness.DIRTY
                    dirty_reason = f"Source {upstream_id} has no freshness."
                else:
                    upstream_freshness = (
                        Freshness.DIRTY
                        if source_node.last_updated > current_node.sources[upstream_id]
                        else Freshness.CLEAN
                    )
                    if upstream_freshness == Freshness.CLEAN:
                        reason = f"Source {upstream_id} has no new data since last run."
        case NodeType.MATERIALISATION:
            materialisation_node: MaterialisationNode = cast(
                MaterialisationNode, upstream_node
            )
            upstream_freshness = materialisation_node.freshness
            if upstream_freshness == Freshness.CLEAN:
                reason = "Upstream node(s) being reused."

    # An SLA (lag_tolerance / build_after) only holds a node back inside its window;
    # it is not required for the catch-up comparison below.
    sla_seconds = current_node.freshness_config.sla_seconds
    window_note = " No window."
    if sla_seconds is not None:
        window_note = (
            f" Window of {sla_seconds // 60} minutes has passed."
            if sla_seconds % 60 == 0
            else f" Window of {sla_seconds} seconds has passed."
        )
        started = window_started or current_node.last_updated
        seconds_since_last_updated = (
            datetime.now(tz=started.tzinfo) - started
        ).total_seconds()

        if seconds_since_last_updated < sla_seconds:
            window = (
                f"{sla_seconds // 60} minutes"
                if sla_seconds % 60 == 0
                else f"{sla_seconds} seconds"
            )
            elapsed = (
                f"{int(seconds_since_last_updated / 60)} minutes"
                if sla_seconds % 60 == 0
                else f"{int(seconds_since_last_updated)} seconds"
            )
            reason = f"Model still within freshness config of {window}. Last updated {elapsed} ago."
            if current_node.freshness_config.inherited_from:
                reason += f" Config inherited from {current_node.freshness_config.inherited_from}."
            if window_from:
                reason += f" Window counted from {window_from}'s last build."
            return (False, reason)

    # A clean upstream still forces a rebuild if it ran more recently than this node
    # (e.g. a concurrent pipeline with a narrower selector advanced the upstream alone),
    # otherwise this node would never catch up to the upstream's newer output.
    match upstream_freshness:
        case Freshness.DIRTY:
            return True, dirty_reason + window_note
        case Freshness.CLEAN:
            return (
                (True, f"Upstream {upstream_id} was built more recently." + window_note)
                if (
                    upstream_node.last_updated
                    and upstream_node.last_updated > current_node.last_updated
                )
                else (False, reason)
            )


def _should_mark_dirty(
    upstream_ids: list[str],
    node: MaterialisationNode,
    dag: ParsedDag,
) -> tuple[bool, str | None]:
    if node.freshness_config.bypass_on_upstream_code_change:
        for u in upstream_ids:
            parent = dag.nodes[u]
            if (
                parent.node_type == NodeType.MATERIALISATION
                and cast(MaterialisationNode, parent).code_changed
            ):
                return True, f"Parent {u}'s code changed; rebuilding inside the window."

    should_be_dirty = False
    reason = None
    started, started_from = window_start(node, dag)
    for upstream_id in upstream_ids:
        should_be_dirty, reason = should_mark_dirty_from_single_upstream(
            upstream_id=upstream_id,
            upstream_node=dag.nodes[upstream_id],
            current_node=node,
            window_started=started,
            window_from=started_from,
        )
        if node.freshness_config.updates_on == "all" and not should_be_dirty:
            return (
                False,
                f"{reason} (node requires all upstream dependents to have new data).",
            )
        if node.freshness_config.updates_on == "any" and should_be_dirty:
            return True, reason
    return should_be_dirty, reason


def _process_node(
    current_id: str, parents: dict[str, list[str]], dag: ParsedDag
) -> None:
    """
    Process a single node to determine if it should be marked dirty based on upstream dependencies.
    """
    node: Node = dag.nodes[current_id]
    if node.node_type != NodeType.MATERIALISATION:
        return

    materialisation_node: MaterialisationNode = cast(MaterialisationNode, node)
    if materialisation_node.freshness == Freshness.CLEAN:
        should_mark_dirty, reason = _should_mark_dirty(
            upstream_ids=parents[current_id], node=materialisation_node, dag=dag
        )
        if should_mark_dirty:
            materialisation_node.freshness = Freshness.DIRTY
        if reason:
            materialisation_node.reason = reason


def _enqueue_children(
    node_id: str,
    children: dict[str, list[str]],
    in_degree: dict[str, int],
    queue: deque[str],
) -> None:
    for child in children[node_id]:
        in_degree[child] -= 1
        if in_degree[child] == 0:
            queue.append(child)


def calculate_nodes_to_run(
    dag: ParsedDag,
    selected_fqns: list[str] | None = None,
    rebuilt_prefixes: tuple[str, ...] | None = None,
):
    # A parent's code change only forces children when that parent is rebuilt in
    # this run: it is in the resolved selection (unknown selection = none) and the
    # command builds its resource type (node-id prefixes; None = every type).
    selected = set(selected_fqns or ())
    for node_id, node in dag.nodes.items():
        if isinstance(node, MaterialisationNode):
            node.code_changed &= node.fqn in selected and (
                rebuilt_prefixes is None or node_id.startswith(rebuilt_prefixes)
            )

    children, parents, in_degree = build_dependency_graphs(dag)

    # Queue for nodes with no upstream dependencies (in_degree 0)
    queue = deque[str]([n for n in dag.nodes if in_degree[n] == 0])

    while queue:
        current = queue.popleft()

        # Process the node to potentially mark it as dirty
        _process_node(current_id=current, parents=parents, dag=dag)

        # Queue children for processing
        _enqueue_children(
            node_id=current, children=children, in_degree=in_degree, queue=queue
        )
