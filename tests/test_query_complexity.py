from dataclasses import replace

import pytest

from sqlscope.query import Query
from sqlscope.query.query_complexity import QueryComplexity


@pytest.fixture
def zero_complexity():
    return QueryComplexity(
        ctes=0,
        set_operations=0,
        subqueries=0,
        max_subquery_depth=0,
        functions=0,
        aggregation_functions=0,
        window_functions=0,
        operators=0,
        distinct_column_references=0,
        projections=0,
        projections_operations=0,
        has_distinct=False,
        table_references=0,
        distinct_table_references=0,
        join_predicates=0,
        where_predicates=0,
        where_operators=0,
        group_by_columns=0,
        having_predicates=0,
        order_by_columns=0,
        has_limit=False,
        has_offset=False,
    )


@pytest.mark.parametrize('field', [
    'ctes', 'set_operations', 'subqueries', 'functions', 'aggregation_functions',
    'window_functions', 'operators', 'distinct_column_references', 'projections',
    'projections_operations', 'table_references', 'distinct_table_references',
    'join_predicates', 'where_predicates', 'where_operators', 'group_by_columns',
    'having_predicates', 'order_by_columns',
])
def test_complexity_adds_counts_without_mutating_operands(zero_complexity, field):
    left = replace(zero_complexity, **{field: 2})
    right = replace(zero_complexity, **{field: 3})

    assert left + right == replace(zero_complexity, **{field: 5})
    assert left == replace(zero_complexity, **{field: 2})
    assert right == replace(zero_complexity, **{field: 3})


@pytest.mark.parametrize('field', [
    'functions', 'aggregation_functions', 'window_functions', 'operators',
    'distinct_column_references', 'projections_operations',
])
def test_complexity_treats_missing_counts_as_zero(zero_complexity, field):
    missing = replace(zero_complexity, **{field: None})
    known = replace(zero_complexity, **{field: 4})

    assert missing + known == known
    assert known + missing == known
    assert missing + missing == zero_complexity


def test_complexity_combines_depth_and_clause_flags(zero_complexity):
    left = replace(zero_complexity, max_subquery_depth=3, has_distinct=True, has_limit=True)
    right = replace(zero_complexity, max_subquery_depth=1, has_offset=True, has_limit=True)
    expected = replace(left, has_offset=True)

    assert left + right == expected
    assert right + left == expected


def test_literal_query_complexity(zero_complexity):
    assert Query('SELECT 1').complexity() == replace(zero_complexity, projections=1)


def test_query_complexity_counts_function_types(zero_complexity):
    query = Query('SELECT LOWER(name), COUNT(*), ROW_NUMBER() OVER () FROM employees')

    assert query.complexity() == replace(
        zero_complexity,
        functions=1,
        aggregation_functions=1,
        window_functions=1,
        distinct_column_references=1,
        projections=3,
        projections_operations=3,
        table_references=1,
        distinct_table_references=1,
    )


def test_query_complexity_includes_a_scalar_subquery(zero_complexity):
    query = Query('SELECT (SELECT id FROM employees LIMIT 1) AS employee_id')

    assert query.complexity() == replace(
        zero_complexity,
        subqueries=1,
        max_subquery_depth=1,
        distinct_column_references=1,
        projections=2,
        table_references=1,
        distinct_table_references=1,
        has_limit=True,
    )


@pytest.mark.xfail(strict=True, reason='Recursive complexity loses the parent nesting level')
def test_query_complexity_counts_nested_scalar_subquery_depth():
    query = Query('SELECT (SELECT (SELECT id FROM employees)) AS employee_id')

    assert query.complexity().max_subquery_depth == 2


@pytest.mark.parametrize('field, expected', [
    pytest.param(
        'functions', 0,
        marks=pytest.mark.xfail(strict=True, reason='Comparison nodes are subtracted from the function count'),
    ),
    pytest.param(
        'operators', 1,
        marks=pytest.mark.xfail(strict=True, reason='Comparisons are counted as both predicates and binary operators'),
    ),
    pytest.param(
        'where_operators', 1,
        marks=pytest.mark.xfail(strict=True, reason='WHERE comparisons are counted as both predicates and binary operators'),
    ),
])
def test_query_complexity_counts_a_single_comparison(field, expected):
    query = Query('SELECT id FROM employees WHERE id > 0')

    assert getattr(query.complexity(), field) == expected


def test_query_complexity_counts_sibling_subqueries_at_the_same_depth():
    query = Query('''
        SELECT (SELECT id FROM employees) AS employee_id,
               (SELECT id FROM departments) AS department_id
    ''')

    complexity = query.complexity()
    assert complexity.subqueries == 2
    assert complexity.max_subquery_depth == 1
    assert complexity.projections == 4
    assert complexity.table_references == 2


def test_query_complexity_counts_clauses_and_repeated_references():
    complexity = Query('''
        SELECT e.id FROM employees AS e
        JOIN departments AS d ON e.department_id = d.id
        WHERE e.id > 10 AND d.id > 1
        GROUP BY e.id
        HAVING COUNT(*) > 2 OR COUNT(*) < 7
        ORDER BY e.id
    ''').complexity()

    assert complexity.table_references == 2
    assert complexity.distinct_table_references == 2
    assert complexity.distinct_column_references == 3
    assert complexity.join_predicates == 1
    assert complexity.where_predicates == 1
    assert complexity.group_by_columns == 1
    assert complexity.having_predicates == 1
    assert complexity.order_by_columns == 1


def test_query_complexity_includes_ctes_and_set_operation_branches(zero_complexity):
    query = Query('''
        WITH first_cte AS (
            SELECT DISTINCT id FROM employees LIMIT 5
            UNION ALL
            SELECT id FROM contractors
        ), second_cte AS (
            SELECT id FROM first_cte OFFSET 1
        )
        SELECT id FROM second_cte
        UNION ALL
        SELECT id FROM managers
    ''')
    expected = replace(
        zero_complexity,
        ctes=2,
        set_operations=2,
        distinct_column_references=5,
        projections=5,
        has_distinct=True,
        table_references=5,
        distinct_table_references=5,
        has_limit=True,
        has_offset=True,
    )

    assert query.complexity() == expected
