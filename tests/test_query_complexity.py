from dataclasses import replace

import pytest
from sqlglot import parse_one

from sqlscope.query import Query
from sqlscope.query.query_complexity import QueryComplexity
from sqlscope.util.ast import FunctionCounts, count_functions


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
        projection_stars=0,
        projections_operations=0,
        has_distinct=False,
        table_references=0,
        distinct_table_references=0,
        join_and_or=0,
        where_and_or=0,
        where_arithmetic_operations=0,
        group_by_columns=0,
        having_and_or=0,
        order_by_columns=0,
        has_limit=False,
        has_offset=False,
    )


@pytest.mark.parametrize('field', [
    'ctes', 'set_operations', 'subqueries', 'functions', 'aggregation_functions',
    'window_functions', 'operators', 'distinct_column_references', 'projections',
    'projection_stars', 'projections_operations', 'table_references', 'distinct_table_references',
    'join_and_or', 'where_and_or', 'where_arithmetic_operations', 'group_by_columns',
    'having_and_or', 'order_by_columns',
])
def test_complexity_adds_counts_without_mutating_operands(zero_complexity, field):
    left = replace(zero_complexity, **{field: 2})
    right = replace(zero_complexity, **{field: 3})

    assert left + right == replace(zero_complexity, **{field: 5})
    assert left == replace(zero_complexity, **{field: 2})
    assert right == replace(zero_complexity, **{field: 3})


@pytest.mark.parametrize('field', [
    'functions', 'aggregation_functions', 'window_functions', 'operators',
    'distinct_column_references', 'projection_stars', 'projections_operations',
])
def test_complexity_preserves_known_counts_when_combining_with_missing_counts(zero_complexity, field):
    missing = replace(zero_complexity, **{field: None})
    known = replace(zero_complexity, **{field: 4})

    assert missing + known == known
    assert known + missing == known
    assert missing + missing == missing


def test_complexity_combines_depth_and_clause_flags(zero_complexity):
    left = replace(zero_complexity, max_subquery_depth=3, has_distinct=True, has_limit=True)
    right = replace(zero_complexity, max_subquery_depth=1, has_offset=True, has_limit=True)
    expected = replace(left, has_offset=True)

    assert left + right == expected
    assert right + left == expected


def test_literal_query_complexity(zero_complexity):
    assert Query('SELECT 1').complexity() == replace(zero_complexity, projections=1)


@pytest.mark.parametrize(('sql', 'projections', 'projection_stars'), [
    ('SELECT id, salary * 2 AS doubled_salary FROM employees', 2, 0),
    ('SELECT * FROM employees', 0, 1),
    ('SELECT e.*, e.id FROM employees AS e', 1, 1),
    ('SELECT e.*, d.*, e.id FROM employees AS e CROSS JOIN departments AS d', 1, 2),
    ('SELECT COUNT(*) FROM employees', 1, 0),
    ('SELECT *, 3 AS c FROM (SELECT 1 AS a, 2 AS b) AS t', 3, 1),
    ('SELECT t.*, 3 AS c FROM (SELECT 1 AS a, 2 AS b) AS t', 3, 1),
    ('WITH t AS (SELECT * FROM employees) SELECT * FROM t UNION ALL SELECT id FROM contractors', 1, 2),
], ids=[
    'explicit-expressions', 'unqualified-star', 'qualified-star', 'multiple-stars',
    'aggregate-argument', 'expanded-star', 'expanded-qualified-star', 'cte-and-union',
])
def test_query_complexity_counts_projections_and_stars(sql, projections, projection_stars):
    complexity = Query(sql).complexity()

    assert (complexity.projections, complexity.projection_stars) == (projections, projection_stars)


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


def test_query_complexity_counts_windowed_aggregate_and_its_argument():
    query = Query('''
        SELECT SUM(ABS(salary)) FILTER (WHERE salary > 0) OVER pay_window
        FROM employees
        WINDOW pay_window AS (ORDER BY id)
    ''')

    complexity = query.complexity()
    assert complexity.functions == 1
    assert complexity.aggregation_functions == 0
    assert complexity.window_functions == 1


def test_query_complexity_counts_each_projection_operation_once():
    complexity = Query('''
        SELECT CORR(x, y), CORR(x, y) OVER (),
               CAST(ABS(x) AS INT) + 1 > 2 AND NOT y IS NULL
        FROM measurements
    ''').complexity()

    assert complexity.aggregation_functions == 1
    assert complexity.window_functions == 1
    assert complexity.functions == 1
    assert complexity.operators == 4
    assert complexity.projections_operations == 9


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


@pytest.mark.parametrize('inner_alias', ['', ' AS t'], ids=['unaliased', 'aliased'])
def test_query_complexity_counts_nested_scalar_subqueries(zero_complexity, inner_alias):
    inner = 'SELECT id FROM employees'
    middle = f'SELECT ({inner}){inner_alias}'
    query = Query(f'SELECT ({middle}) AS employee_id')

    assert [(subquery.sql, clause, depth)
            for subquery, clause, depth in query.main_query.selects[0].subqueries] == [
        (middle, 'SELECT', 1),
        (inner, 'SELECT', 2),
    ]
    assert query.complexity() == replace(
        zero_complexity,
        subqueries=2,
        max_subquery_depth=2,
        distinct_column_references=1,
        projections=3,
        table_references=1,
        distinct_table_references=1,
    )


@pytest.mark.parametrize('sql, expected', [
    ('1 > 2', FunctionCounts(predicate=1)),
    ('x IS NULL', FunctionCounts(predicate=1)),
    ('x IS DISTINCT FROM y', FunctionCounts(predicate=1)),
    ("x LIKE 'a%'", FunctionCounts(predicate=1)),
    ('x IN (1, 2)', FunctionCounts(predicate=1)),
    ('x BETWEEN 1 AND 2', FunctionCounts(predicate=1)),
    ('EXISTS (SELECT 1)', FunctionCounts(predicate=1)),
    ('x NOT IN (1, 2)', FunctionCounts(predicate=1)),
    ('-x', FunctionCounts()),
    ('x - -y', FunctionCounts(arithmetic=1)),
    ('x / y & z ^ w', FunctionCounts(arithmetic=3)),
    ('x % y', FunctionCounts()),
    ('SUM(ABS(-x) + CAST(y AS INT)) OVER ()', FunctionCounts(window=1, other=1, arithmetic=1, cast=1)),
    ('-x + 2 * y', FunctionCounts(arithmetic=2)),
    ('x || y', FunctionCounts()),
    ('x > 0 AND NOT y = 1 OR z IS NULL', FunctionCounts(
        connector=2, predicate=3,
    )),
])
def test_ast_counts_each_operator_in_one_category(sql, expected):
    assert count_functions(parse_one(sql)) == expected


def test_ast_distinguishes_postgres_caret_from_power():
    expr = parse_one('x ^ POWER(y, 2)', read='postgres')
    assert count_functions(expr) == FunctionCounts(arithmetic=1, other=1)


def test_ast_ignores_mysql_logical_xor():
    assert count_functions(parse_one('x XOR y', read='mysql')) == FunctionCounts()


def test_query_complexity_counts_comparisons_once_per_clause():
    complexity = Query('SELECT 1 > 2 FROM employees WHERE id > 0').complexity()

    assert complexity.functions == 0
    assert complexity.operators == 2
    assert complexity.where_arithmetic_operations == 1
    assert complexity.projections_operations == 1


def test_query_complexity_counts_where_and_or():
    complexity = Query(
        'SELECT id FROM employees WHERE id > 0 AND NOT salary = 0'
    ).complexity()

    assert complexity.functions == 0
    assert complexity.where_and_or == 1
    assert complexity.operators == 3
    assert complexity.where_arithmetic_operations == 3


def test_query_complexity_counts_join_and_or():
    complexity = Query('''
        SELECT e.id FROM employees AS e
        JOIN departments AS d ON e.department_id = d.id OR e.backup_department_id = d.id
    ''').complexity()

    assert complexity.join_and_or == 1
    assert complexity.operators == 2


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
    assert complexity.join_and_or == 0
    assert complexity.where_and_or == 1
    assert complexity.group_by_columns == 1
    assert complexity.having_and_or == 1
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


@pytest.mark.parametrize('sources, expected', [
    ('a', (0, 0, 0, 0, 0)),
    ('a NATURAL JOIN b NATURAL LEFT JOIN c', (2, 0, 0, 0, 0)),
    ('a JOIN b ON a.id = b.id INNER JOIN c ON b.id = c.id', (0, 2, 0, 0, 0)),
    ('a JOIN b USING (id)', (0, 1, 0, 0, 0)),
    ('a LEFT JOIN b ON a.id = b.id RIGHT OUTER JOIN c ON b.id = c.id', (0, 0, 2, 0, 0)),
    ('a FULL OUTER JOIN b ON a.id = b.id', (0, 0, 1, 0, 0)),
    ('a CROSS JOIN b, c', (0, 0, 0, 0, 2)),
    ('s.a x JOIN t.a y ON x.id = y.id', (0, 1, 0, 0, 0)),
    ('a x JOIN a y ON x.id = y.id JOIN a z ON z.id = y.id CROSS JOIN b p CROSS JOIN b q',
     (0, 2, 0, 2, 2)),
])
def test_query_complexity_counts_join_types(sources, expected):
    counts = Query(f'SELECT 1 FROM {sources}').complexity()
    assert (counts.joins_natural, counts.joins_inner, counts.joins_outer,
            counts.joins_self, counts.joins_cross) == expected


def test_join_counts_are_scoped_to_each_select():
    counts = Query('SELECT 1 FROM a CROSS JOIN (SELECT 1 FROM a JOIN b ON a.id = b.id) t').complexity()
    assert counts.joins_inner == 1
    assert counts.joins_cross == 1
    assert counts.joins_self == 0
