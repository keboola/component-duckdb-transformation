import datetime

import duckdb
import pytest
from keboola.component.exceptions import UserException

from configuration import Block, Code
from query_orchestrator import BlockOrchestrator


def _plan_for(blocks):
    orchestrator = BlockOrchestrator(connection=None)
    orchestrator.add_queries_from_blocks(blocks)
    return orchestrator.build_block_execution_plan()


def _flat_order(plan):
    """Query names flattened in execution order across all batches of block 0."""
    return [query.name for batch in plan.blocks[0].batches for query in batch]


def test_recreating_same_table_in_block_is_not_a_cycle():
    # build -> adjust (reads build's bsm_03) -> final (recreates bsm_03).
    # Last-writer-wins wrongly binds `adjust` to `final`, producing a false cycle.
    blocks = [
        Block(
            name="reconciliation block",
            codes=[
                Code(name="build", script=["CREATE OR REPLACE TABLE bsm_03 AS SELECT * FROM bsm_02"]),
                Code(
                    name="adjust",
                    script=["CREATE OR REPLACE TABLE bsm_03_adj AS SELECT * FROM bsm_03 JOIN refh USING (pc)"],
                ),
                Code(name="final", script=["CREATE OR REPLACE TABLE bsm_03 AS SELECT * FROM bsm_03_adj"]),
            ],
        )
    ]

    plan = _plan_for(blocks)  # must not raise

    order = _flat_order(plan)
    assert order.index("build") < order.index("adjust") < order.index("final")


def test_single_producer_written_after_reader_is_reordered():
    # The DAG must still reorder a reader after its (only) producer even when
    # the producer is written later in the block.
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="reader", script=["CREATE OR REPLACE TABLE b AS SELECT * FROM a"]),
                Code(name="creator", script=["CREATE OR REPLACE TABLE a AS SELECT 1 AS id"]),
            ],
        )
    ]
    order = _flat_order(_plan_for(blocks))
    assert order.index("creator") < order.index("reader")


def test_insert_runs_after_create_of_same_table():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="create_t", script=["CREATE TABLE t (id INTEGER)"]),
                Code(name="insert_t", script=["INSERT INTO t SELECT 1"]),
            ],
        )
    ]
    order = _flat_order(_plan_for(blocks))
    assert order.index("create_t") < order.index("insert_t")


def test_case_variant_dependency_is_wired_across_statements():
    # Reader references BSM (upper) of a table created as bsm (lower);
    # the planner must still schedule the creator first (separate batch).
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="create", script=["CREATE OR REPLACE TABLE bsm AS SELECT 1 AS id"]),
                Code(name="read", script=["CREATE OR REPLACE TABLE report AS SELECT * FROM BSM"]),
            ],
        )
    ]
    batches = _plan_for(blocks).blocks[0].batches
    assert [q.name for q in batches[0]] == ["create"]
    assert "read" in [q.name for q in batches[1]]


def test_genuine_cycle_still_raises():
    # a depends on b, b depends on a -> unresolvable, must still raise.
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="q1", script=["CREATE TABLE a AS SELECT * FROM b"]),
                Code(name="q2", script=["CREATE TABLE b AS SELECT * FROM a"]),
            ],
        )
    ]
    with pytest.raises(UserException, match="Circular dependency detected among queries in block"):
        _plan_for(blocks)


def test_multi_output_producer_read_by_multiple_dependencies():
    # One query creates two tables (single script, two statements); a later
    # query reads both. This produces two producer->reader edges with the same
    # source; the planner must still schedule correctly (edges are self-balancing).
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="make_ab", script=["CREATE TABLE a AS SELECT 1 AS id; CREATE TABLE b AS SELECT 1 AS id;"]),
                Code(name="join_ab", script=["CREATE TABLE c AS SELECT * FROM a JOIN b USING (id)"]),
            ],
        )
    ]
    order = _flat_order(_plan_for(blocks))
    assert order.index("make_ab") < order.index("join_ab")


def test_statement_reading_and_recreating_same_table_is_not_a_cycle():
    # A statement whose table appears in BOTH its dependencies and its outputs
    # (here an UPDATE that reads the table it updates) after a prior CREATE of
    # that table produces a duplicate producer->reader edge; it must not be
    # reported as a circular dependency.
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="seed", script=["CREATE TABLE t AS SELECT 1 AS id, 5 AS v"]),
                Code(name="bump", script=["UPDATE t SET v = (SELECT max(v) FROM t)"]),
            ],
        )
    ]
    order = _flat_order(_plan_for(blocks))
    assert order.index("seed") < order.index("bump")


def test_reader_before_all_producers_of_recreated_table_waits_for_final():
    # A reader written before a table that is CREATEd twice later must still wait
    # until the table is fully built (bind to the last producer), not run before
    # the table exists.
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="reader", script=["CREATE TABLE report AS SELECT * FROM x"]),
                Code(name="p1", script=["CREATE TABLE x AS SELECT 1 AS id"]),
                Code(name="p2", script=["CREATE OR REPLACE TABLE x AS SELECT 2 AS id"]),
            ],
        )
    ]
    order = _flat_order(_plan_for(blocks))
    assert order.index("p1") < order.index("p2") < order.index("reader")


def _batch_index(plan, name):
    """Index of the batch (within block 0) that contains query ``name``."""
    for i, batch in enumerate(plan.blocks[0].batches):
        if name in [q.name for q in batch]:
            return i
    raise AssertionError(f"{name} not scheduled")


def test_reader_between_producers_runs_before_the_recreation():
    # create t -> read t (into an independent table) -> recreate t.
    # The reader is bound after the first producer, but it must also be ordered
    # BEFORE the second producer; otherwise the re-creation can land in the same
    # parallel batch as the read and race it (reader sees the wrong version).
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="create_t", script=["CREATE TABLE t AS SELECT 1 AS id"]),
                Code(name="read_t", script=["CREATE TABLE u AS SELECT * FROM t"]),
                Code(name="recreate_t", script=["CREATE OR REPLACE TABLE t AS SELECT 2 AS id"]),
            ],
        )
    ]
    plan = _plan_for(blocks)
    # The read must complete in an earlier batch than the re-creation, never
    # alongside it.
    assert _batch_index(plan, "create_t") < _batch_index(plan, "read_t")
    assert _batch_index(plan, "read_t") < _batch_index(plan, "recreate_t")


def test_install_and_load_in_one_code_run_in_script_order():
    # Statements of one code are split into separate queries. INSTALL and LOAD
    # touch no tables, so without explicit ordering they land in one parallel
    # batch and LOAD can run before INSTALL has downloaded the extension.
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="ext",
                    script=[
                        "INSTALL httpfs;",
                        "LOAD httpfs;",
                        "CREATE TABLE a AS SELECT 1 AS id;",
                        "CREATE TABLE b AS SELECT 2 AS id;",
                    ],
                )
            ],
        )
    ]
    plan = _plan_for(blocks)
    assert _batch_index(plan, "ext_0") < _batch_index(plan, "ext_1")
    assert _batch_index(plan, "ext_1") < _batch_index(plan, "ext_2")
    assert _batch_index(plan, "ext_2") == _batch_index(plan, "ext_3")


def test_barrier_waits_for_earlier_statements_of_its_code():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "CREATE TABLE a AS SELECT 1 AS id;",
                        "ATTACH ':memory:' AS db2;",
                        "CREATE TABLE db2.c AS SELECT 3 AS id;",
                    ],
                )
            ],
        )
    ]
    plan = _plan_for(blocks)
    assert _batch_index(plan, "code_0") < _batch_index(plan, "code_1") < _batch_index(plan, "code_2")


def test_barrier_does_not_serialize_other_codes_of_the_block():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="ext", script=["INSTALL httpfs;", "LOAD httpfs;"]),
                Code(name="other", script=["CREATE TABLE c AS SELECT 1 AS id"]),
            ],
        )
    ]
    plan = _plan_for(blocks)
    assert _batch_index(plan, "other") == _batch_index(plan, "ext_0")


def test_barrier_between_reader_and_later_producer_is_not_a_cycle():
    # The reader is bound after the later producer (existing behaviour). A
    # barrier between them must not add the opposite edge and close a cycle.
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "CREATE TABLE report AS SELECT * FROM x;",
                        "SET threads = 2;",
                        "CREATE TABLE x AS SELECT 1 AS id;",
                    ],
                )
            ],
        )
    ]
    plan = _plan_for(blocks)  # must not raise
    assert _batch_index(plan, "code_2") < _batch_index(plan, "code_0")


def test_session_statement_runs_before_other_queries_of_block():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "SET TimeZone = 'UTC'",
                        "SET VARIABLE snapshot_date = DATE '2026-10-20'",
                        "CREATE TABLE out AS SELECT getvariable('snapshot_date') AS d",
                    ],
                ),
                Code(name="other", script=["CREATE TABLE other AS SELECT 1 AS id"]),
            ],
        )
    ]
    batches = [[q.name for q in batch] for batch in _plan_for(blocks).blocks[0].batches]
    assert batches == [["code_0"], ["code_1"], ["code_2", "other"]]


def test_session_statement_waits_for_tables_it_reads():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="unrelated", script=["CREATE TABLE u AS SELECT 1 AS id"]),
                Code(name="params", script=["CREATE TABLE params AS SELECT DATE '2026-10-20' AS d"]),
                Code(name="set_var", script=["SET VARIABLE d = (SELECT max(d) FROM params)"]),
                Code(name="use_var", script=["CREATE TABLE out AS SELECT getvariable('d') AS d"]),
            ],
        )
    ]
    plan = _plan_for(blocks)
    assert _batch_index(plan, "params") < _batch_index(plan, "set_var")
    assert _batch_index(plan, "unrelated") < _batch_index(plan, "set_var")
    assert _batch_index(plan, "set_var") < _batch_index(plan, "use_var")


def test_session_statement_between_reader_and_its_later_producer_is_not_a_cycle():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="reader", script=["CREATE TABLE report AS SELECT * FROM x"]),
                Code(name="set_tz", script=["SET TimeZone = 'UTC'"]),
                Code(name="producer", script=["CREATE TABLE x AS SELECT 1 AS id"]),
            ],
        )
    ]
    order = _flat_order(_plan_for(blocks))
    assert order.index("set_tz") < order.index("producer") < order.index("reader")


def test_session_statement_keeps_author_position_among_other_queries():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="before", script=["CREATE TABLE before_t AS SELECT 1 AS id"]),
                Code(name="set_tz", script=["SET TimeZone = 'UTC'"]),
                Code(name="after", script=["CREATE TABLE after_t AS SELECT 1 AS id"]),
            ],
        )
    ]
    batches = [[q.name for q in batch] for batch in _plan_for(blocks).blocks[0].batches]
    assert batches == [["before"], ["set_tz"], ["after"]]


def _run(blocks, threads=4):
    connection = duckdb.connect()
    orchestrator = BlockOrchestrator(connection=connection, max_workers=threads)
    orchestrator.add_queries_from_blocks(blocks)
    orchestrator.execute()
    return connection


def test_session_state_is_propagated_to_following_blocks():
    blocks = [
        Block(
            name="Block 1",
            codes=[Code(name="set", script=["SET VARIABLE test_var = 42", "SET TimeZone = 'America/New_York'"])],
        ),
        Block(
            name="Block 2",
            codes=[
                Code(
                    name="check",
                    script=[
                        "CREATE TABLE out AS SELECT getvariable('test_var') AS v, current_setting('TimeZone') AS tz",
                    ],
                )
            ],
        ),
    ]
    connection = _run(blocks)
    assert connection.execute("SELECT v, tz FROM out").fetchall() == [(42, "America/New_York")]


def test_session_state_is_applied_to_parallel_queries_of_same_code():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "SET TimeZone = 'UTC'",
                        "SET VARIABLE snapshot_date = DATE '2026-10-20'",
                        "CREATE TABLE a AS SELECT getvariable('snapshot_date') AS d, current_setting('TimeZone') AS tz",
                        "CREATE TABLE b AS SELECT getvariable('snapshot_date') AS d, current_setting('TimeZone') AS tz",
                    ],
                )
            ],
        )
    ]
    connection = _run(blocks)
    expected = [(datetime.date(2026, 10, 20), "UTC")]
    assert connection.execute("SELECT d, tz FROM a").fetchall() == expected
    assert connection.execute("SELECT d, tz FROM b").fetchall() == expected


def test_session_state_keeps_types_and_resets():
    blocks = [
        Block(
            name="Block 1",
            codes=[
                Code(
                    name="set",
                    script=[
                        "SET TimeZone = 'America/New_York'",
                        "SET VARIABLE ts = TIMESTAMPTZ '2026-10-20 10:00:00+02'",
                        "SET VARIABLE items = ['a,b', NULL]",
                        "SET VARIABLE nothing = NULL::DATE",
                        "SET VARIABLE dropped = 1",
                        "RESET VARIABLE dropped",
                    ],
                )
            ],
        ),
        Block(
            name="Block 2",
            codes=[
                Code(
                    name="check",
                    script=[
                        "CREATE TABLE out AS SELECT "
                        "getvariable('ts') = TIMESTAMPTZ '2026-10-20 08:00:00+00' AS ts_ok, "
                        "typeof(getvariable('ts')) AS ts_type, "
                        "getvariable('items') AS items, "
                        "getvariable('nothing') IS NULL AS nothing_is_null, "
                        "typeof(getvariable('nothing')) AS nothing_type, "
                        "getvariable('dropped') IS NULL AS dropped",
                    ],
                )
            ],
        ),
    ]
    connection = _run(blocks)
    assert connection.execute("SELECT * FROM out").fetchall() == [
        (True, "TIMESTAMP WITH TIME ZONE", ["a,b", None], True, "DATE", True)
    ]


def test_variable_set_twice_gives_each_reader_the_value_set_above_it():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "SET VARIABLE x = 1",
                        "CREATE TABLE r1 AS SELECT getvariable('x') AS v",
                        "SET VARIABLE x = 2",
                        "CREATE TABLE r2 AS SELECT getvariable('x') AS v",
                    ],
                )
            ],
        )
    ]
    connection = _run(blocks)
    assert connection.execute("SELECT v FROM r1").fetchall() == [(1,)]
    assert connection.execute("SELECT v FROM r2").fetchall() == [(2,)]


def test_setting_does_not_apply_to_queries_written_before_it():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(name="before", script=["CREATE TABLE before_t AS SELECT current_setting('TimeZone') AS tz"]),
                Code(name="set_tz", script=["SET TimeZone = 'America/New_York'"]),
                Code(name="after", script=["CREATE TABLE after_t AS SELECT current_setting('TimeZone') AS tz"]),
            ],
        )
    ]
    connection = _run(blocks)
    [(default_tz,)] = duckdb.connect().execute("SELECT current_setting('TimeZone')").fetchall()
    assert connection.execute("SELECT tz FROM before_t").fetchall() == [(default_tz,)]
    assert connection.execute("SELECT tz FROM after_t").fetchall() == [("America/New_York",)]


def test_session_statement_order_does_not_create_false_cycle():
    # Two SET statements read a table that the block creates twice. Table dependencies
    # force `probe_after` (bound to the final version) to run after `rebuild`, and
    # `probe_before` to run before it -- the opposite of their author order. Keeping the
    # author order between session statements must not win here, or the block fails with
    # a spurious "Circular dependency detected" error.
    blocks = [
        Block(
            name="snapshot block",
            codes=[
                Code(name="probe_after", script=["SET VARIABLE later = (SELECT max(x) FROM t2)"]),
                Code(name="build", script=["CREATE OR REPLACE TABLE t2 AS SELECT 1 AS x"]),
                Code(name="probe_before", script=["SET VARIABLE earlier = (SELECT max(x) FROM t2)"]),
                Code(name="rebuild", script=["CREATE OR REPLACE TABLE t2 AS SELECT 2 AS x"]),
            ],
        )
    ]

    plan = _plan_for(blocks)  # must not raise

    order = _flat_order(plan)
    assert order.index("probe_before") < order.index("rebuild")
    assert order.index("rebuild") < order.index("probe_after")


def test_session_statement_never_shares_a_batch_with_another_query():
    # Session state is captured into orchestrator state after a SET runs, so a session
    # statement must never execute concurrently with anything else in its block.
    blocks = [
        Block(
            name="mixed block",
            codes=[
                Code(name="independent_a", script=["CREATE OR REPLACE TABLE a AS SELECT 1"]),
                Code(name="set_tz", script=["SET TimeZone = 'UTC'"]),
                Code(name="independent_b", script=["CREATE OR REPLACE TABLE b AS SELECT 2"]),
            ],
        )
    ]

    plan = _plan_for(blocks)

    for batch in plan.blocks[0].batches:
        if any(query.is_session for query in batch):
            assert len(batch) == 1, "a session statement must run alone in its batch"


def test_session_variable_that_cannot_be_passed_on_fails_explicitly():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="set",
                    script=["SET VARIABLE u = union_value(num := 2)::UNION(num INTEGER, str VARCHAR)"],
                )
            ],
        )
    ]
    with pytest.raises(UserException, match="Variable 'u' of type UNION"):
        _run(blocks)


def test_session_state_round_trips_complex_types():
    values = {
        "blob": "'\\xAA\\x00ab'::BLOB",
        "struct_value": "{'a': 'it''s, \"x\"', 'b': [1, NULL], 'c': {'d': DATE '2026-01-01'}}",
        "map_value": "MAP {'k,1': [1.5, 2.25], 'k2': []}",
        "dec": "123.4500::DECIMAL(18,4)",
        "flt": "1.1::FLOAT",
        "nan": "'NaN'::DOUBLE",
        "iv": "INTERVAL '1 month 2 days 3 seconds'",
        "huge": "170141183460469231731687303715884105727::HUGEINT",
        "ts_ns": "'2026-01-01 00:00:00.123456789'::TIMESTAMP_NS",
        "js": '\'{"a": [1, "b"]}\'::JSON',
        "fixed": "[1, 2, 3]::INTEGER[3]",
        "text": "'line1\nline2 \\ ''q'''",
        "nested": "[MAP {1: {'x': 'y'}}]",
    }
    connection = duckdb.connect()
    expected = {}
    for name, sql in values.items():
        expected[name] = connection.execute(f"SELECT {sql}::VARCHAR, typeof({sql})").fetchone()
    blocks = [
        Block(
            name="Block 1",
            codes=[Code(name="set", script=[f"SET VARIABLE {name} = {sql}" for name, sql in values.items()])],
        ),
        Block(
            name="Block 2",
            codes=[
                Code(
                    name="check",
                    script=[
                        "CREATE TABLE out AS "
                        + " UNION ALL ".join(
                            f"SELECT '{name}' AS name, getvariable('{name}')::VARCHAR AS v, "
                            f"typeof(getvariable('{name}')) AS t"
                            for name in values
                        )
                    ],
                )
            ],
        ),
    ]
    orchestrator = BlockOrchestrator(connection=connection, max_workers=4)
    orchestrator.add_queries_from_blocks(blocks)
    orchestrator.execute()
    actual = {name: (v, t) for name, v, t in connection.execute("SELECT name, v, t FROM out").fetchall()}
    assert actual == expected


def test_output_table_stays_exportable_after_set_schema():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "CREATE SCHEMA staging",
                        "SET schema = 'staging'",
                        "CREATE TABLE out AS SELECT 1 AS id",
                    ],
                )
            ],
        )
    ]
    # The component exports output tables from this connection, which never ran the SET.
    connection = _run(blocks)
    assert connection.execute("SELECT id FROM out").fetchall() == [(1,)]


def test_output_table_stays_exportable_after_set_search_path():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "CREATE SCHEMA staging",
                        "SET search_path = 'staging'",
                        "CREATE TABLE out AS SELECT 1 AS id",
                    ],
                )
            ],
        )
    ]
    connection = _run(blocks)
    assert connection.execute("SELECT id FROM out").fetchall() == [(1,)]


def test_attached_database_set_schema_does_not_abort():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "ATTACH ':memory:' AS scratch",
                        "CREATE SCHEMA scratch.staging",
                        "SET schema = 'scratch.staging'",
                        "CREATE TABLE out AS SELECT 1 AS id",
                    ],
                )
            ],
        )
    ]
    connection = _run(blocks)
    assert connection.execute("SELECT id FROM out").fetchall() == [(1,)]


def test_pivot_set_variable_is_propagated():
    blocks = [
        Block(
            name="B",
            codes=[
                Code(
                    name="code",
                    script=[
                        "SET VARIABLE x = (PIVOT (SELECT 'a' AS k, 1 AS v) ON k USING SUM(v))",
                        "CREATE TABLE report AS SELECT getvariable('x') AS id",
                    ],
                )
            ],
        )
    ]
    connection = _run(blocks)
    assert connection.execute("SELECT id FROM report").fetchall() == [(1,)]
