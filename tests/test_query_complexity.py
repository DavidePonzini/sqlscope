from dataclasses import fields, replace

import pytest
from sqlglot import parse_one

from sqlscope.query import Query
from sqlscope.query.query_complexity import QueryComplexity
from sqlscope.util.ast import FunctionCounts, count_functions


@pytest.fixture
def zero_complexity():
    return QueryComplexity(**{
        field.name: False if field.type is bool else 0
        for field in fields(QueryComplexity)
    })


@pytest.mark.parametrize('field', [
    field.name for field in fields(QueryComplexity)
    if field.type is int and field.name != 'max_subquery_depth'
])
def test_complexity_adds_counts_without_mutating_operands(zero_complexity, field):
    left = replace(zero_complexity, **{field: 2})
    right = replace(zero_complexity, **{field: 3})

    assert left + right == replace(zero_complexity, **{field: 5})
    assert left == replace(zero_complexity, **{field: 2})
    assert right == replace(zero_complexity, **{field: 3})


def test_zero_complexity_is_additive_identity(zero_complexity):
    counts = Query('SELECT a.x + 1 FROM a JOIN b ON a.id = b.id WHERE b.y > 0').complexity()
    assert counts + zero_complexity == zero_complexity + counts == counts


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


def test_query_complexity_counts_only_arithmetic_in_projection_operations():
    complexity = Query('''
        SELECT CORR(x, y), CORR(x, y) OVER (),
               CAST(ABS(x) AS INT) + 1 > 2 AND NOT y IS NULL
        FROM measurements
    ''').complexity()

    assert complexity.aggregation_functions == 1
    assert complexity.window_functions == 1
    assert complexity.functions == 2
    assert complexity.projections_operations == 1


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


def test_query_complexity_excludes_comparisons_from_arithmetic():
    complexity = Query('SELECT 1 > 2 FROM employees WHERE id > 0').complexity()

    assert complexity.functions == 0
    assert complexity.where_inequalities == 1
    assert complexity.where_arithmetic_operations == 0
    assert complexity.projections_operations == 0


def test_query_complexity_counts_where_and_or():
    complexity = Query(
        'SELECT id FROM employees WHERE id > 0 AND NOT salary = 0'
    ).complexity()

    assert complexity.functions == 0
    assert complexity.where_and_or == 1
    assert complexity.where_equalities == 1
    assert complexity.where_inequalities == 1
    assert complexity.where_arithmetic_operations == 0


def test_join_disjunction_counts_as_one_where_condition():
    complexity = Query('''
        SELECT e.id FROM employees AS e
        JOIN departments AS d ON e.department_id = d.id OR e.backup_department_id = d.id
    ''').complexity()

    assert complexity.join_and_or == 0
    assert complexity.joins_equalities == 0
    assert complexity.where_and_or == 1
    assert complexity.where_equalities == 2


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
    assert counts.from_subqueries == 1


@pytest.mark.parametrize('source', ['t1, t2 WHERE', 't1 JOIN t2 ON'])
def test_conditions_classified_independently_of_clause(source):
    query = Query(f'''
        SELECT 1 FROM {source} t1.x > t2.y AND t1.id = t2.id
            AND t1.x = t1.y AND t2.y + 1 < 10
            AND (t1.a = t2.a OR t1.b = t2.b)
    ''')
    select = query.main_query.selects[0]
    assert [c.sql() for c in select.get_join_conditions()] == ['t1.x > t2.y', 't1.id = t2.id']
    assert [c.sql() for c in select.get_where_conditions()] == [
        't1.x = t1.y', 't2.y + 1 < 10', 't1.a = t2.a OR t1.b = t2.b',
    ]
    assert [(a.sql(), b.sql()) for a, b in select.get_join_equalities()] == [('t1.id', 't2.id')]

    counts = query.complexity()
    assert counts.join_and_or == 1
    assert counts.joins_equalities == counts.joins_inequalities == 1
    assert counts.joins_arithmetic_operations == 0
    assert counts.where_and_or == 3
    assert counts.where_equalities == 3
    assert counts.where_inequalities == counts.where_arithmetic_operations == 1


def test_self_join_conditions_and_filters_from_both_clauses():
    query = Query('''
        SELECT 1 FROM employees e JOIN employees m
        ON e.manager_id = m.id AND m.active = 1
        WHERE e.salary + 5 > m.salary AND e.id = e.id
    ''')
    select = query.main_query.selects[0]
    assert [c.sql() for c in select.get_join_conditions()] == [
        'e.manager_id = m.id', 'e.salary + 5 > m.salary',
    ]
    assert [c.sql() for c in select.get_where_conditions()] == ['m.active = 1', 'e.id = e.id']
    counts = query.complexity()
    assert counts.joins_arithmetic_operations == 1
    assert counts.where_arithmetic_operations == 0
    assert counts.where_equalities == 2


@pytest.mark.parametrize('sources, inner, cross', [
    ('a, b WHERE a.x > b.y', 1, 0),
    ('a CROSS JOIN b WHERE a.x = b.y', 1, 0),
    ('a, b WHERE a.x = 1 OR a.x = b.y', 0, 1),
    ('a, b, c WHERE a.x = b.x AND a.y = b.y', 1, 1),
    ('a, b, c WHERE a.x = c.x AND b.y = c.y', 2, 0),
    ('a, b JOIN c ON b.id = c.id WHERE a.x = c.x', 2, 0),
])
def test_cartesian_products_account_for_join_conditions(sources, inner, cross):
    counts = Query(f'SELECT 1 FROM {sources}').complexity()
    assert (counts.joins_inner, counts.joins_cross) == (inner, cross)


def test_connectors_do_not_span_clauses():
    counts = Query('''
        SELECT 1 FROM a JOIN b ON a.id = b.id AND b.x = 1
        JOIN c ON b.id = c.id AND c.x = 2 WHERE a.x = 3
    ''').complexity()
    assert counts.join_and_or == counts.where_and_or == 0
    assert counts.joins_equalities == 2
    assert counts.where_equalities == 3


def test_distinct_tables_ignore_aliases_and_preserve_schema():
    counts = Query('SELECT 1 FROM s.t a, s.t b, other.t c').complexity()
    assert counts.table_references == 3
    assert counts.distinct_table_references == 2
    assert counts.joins_self == 1


def test_from_subqueries_exclude_scalar_comparisons():
    counts = Query('''
        SELECT * FROM (SELECT 1 AS id) a JOIN (SELECT 2 AS id) b ON a.id = b.id
        WHERE a.id = (SELECT 3)
    ''').complexity()
    assert counts.subqueries == 3
    assert counts.from_subqueries == 2


def test_schema_qualified_columns_distinguish_same_named_tables():
    counts = Query('SELECT 1 FROM s.t, r.t WHERE s.t.id = r.t.id').complexity()
    assert counts.distinct_column_references == counts.distinct_table_references == 2
    assert counts.joins_inner == counts.joins_equalities == 1
    assert counts.joins_cross == counts.joins_self == counts.where_equalities == 0


def test_disjunction_preserves_original_operations():
    counts = Query('SELECT 1 FROM a WHERE (x = 1 AND y = 2) OR z + 1 = 3').complexity()
    assert counts.where_equalities == 3
    assert counts.where_and_or == 2
    assert counts.where_arithmetic_operations == 1


def test_parenthesized_conjunction_keeps_join_comparisons():
    counts = Query('SELECT 1 FROM a, b WHERE ((a.id = b.id AND a.x = 1) AND b.y = 2)').complexity()
    assert counts.joins_equalities == 1
    assert counts.where_equalities == 2
    assert counts.where_and_or == 1


def test_case_and_cast_each_count_once():
    counts = Query('SELECT CAST(CASE WHEN x = 1 THEN 2 WHEN x = 2 THEN 3 END AS INT) FROM t').complexity()
    assert counts.functions == 2
    assert counts.projections_operations == 0


def test_using_counts_one_equality_per_column():
    counts = Query('SELECT 1 FROM a JOIN b USING (id, name)').complexity()
    assert counts.joins_equalities == 2
    assert counts.join_and_or == 0


def test_null_safe_comparisons():
    counts = Query('''
        SELECT 1 FROM a JOIN b ON a.id IS NOT DISTINCT FROM b.id AND a.x IS DISTINCT FROM b.x
        WHERE a.y IS DISTINCT FROM 1 AND b.z IS NOT DISTINCT FROM 2
    ''').complexity()
    assert counts.joins_equalities == counts.joins_inequalities == 1
    assert counts.where_equalities == counts.where_inequalities == 1


@pytest.mark.parametrize('suffix, cross', [('', 1), (' WHERE a.id = b.id', 0)])
def test_join_on_true(suffix, cross):
    counts = Query('SELECT 1 FROM a JOIN b ON (TRUE)' + suffix).complexity()
    assert counts.joins_cross == cross
    assert counts.joins_inner == 1 - cross


def test_group_by_expression_counts_referenced_columns():
    counts = Query('SELECT 1 FROM t GROUP BY x + y, LOWER(z)').complexity()
    assert counts.group_by_columns == 3


def test_distinct_references_across_branches_and_ctes():
    counts = Query('''
        WITH c AS (SELECT id FROM t)
        SELECT a.id FROM t a UNION ALL SELECT b.id FROM t b UNION ALL SELECT id FROM c
    ''').complexity()
    assert counts.table_references == 4
    assert counts.distinct_table_references == counts.distinct_column_references == 2


@pytest.mark.parametrize('operation, suffix, distinct, limit, offset', [
    ('UNION ALL', '', False, False, False),
    ('UNION', 'LIMIT 0', True, True, False),
    ('INTERSECT', 'OFFSET 0', True, False, True),
    ('EXCEPT', 'LIMIT 3 OFFSET 2', True, True, True),
    ('UNION ALL', 'ORDER BY 1 LIMIT 0 OFFSET 0', False, True, True),
])
def test_set_operation_complexity_flags(operation, suffix, distinct, limit, offset):
    counts = Query(f'SELECT 1 {operation} SELECT 2 {suffix}').complexity()

    assert counts.has_distinct is distinct
    assert counts.has_limit is limit
    assert counts.has_offset is offset


def test_set_operation_preserves_branch_modifiers():
    counts = Query('''
        (SELECT DISTINCT x FROM a ORDER BY x LIMIT 1)
        UNION ALL SELECT x FROM b OFFSET 2
    ''').complexity()

    assert counts.has_distinct
    assert counts.has_limit
    assert counts.has_offset
    assert counts.order_by_columns == 1


@pytest.mark.parametrize('operation', ['UNION ALL', 'INTERSECT', 'EXCEPT'])
@pytest.mark.parametrize('order_by, expected', [('1', 1), ('x DESC, y ASC', 2), ('x + y', 2)])
def test_set_operation_counts_trailing_order_by(operation, order_by, expected):
    counts = Query(f'SELECT x, y FROM a {operation} SELECT x, y FROM b ORDER BY {order_by}').complexity()

    assert counts.order_by_columns == expected


def test_order_by_expression_counts_referenced_columns():
    counts = Query('SELECT 1 FROM t ORDER BY x + y, LOWER(z)').complexity()

    assert counts.order_by_columns == 3


def test_branch_and_trailing_order_by_are_counted_once_each():
    counts = Query('''
        (SELECT x, y FROM a ORDER BY x LIMIT 1)
        UNION ALL SELECT x, y FROM b
        UNION ALL SELECT x, y FROM c ORDER BY x, y
    ''').complexity()

    assert counts.order_by_columns == 3


def test_set_operation_includes_functions_in_trailing_order_by():
    counts = Query('''
        SELECT LOWER(x) AS name FROM a UNION ALL SELECT x FROM b
        ORDER BY LENGTH(name)
    ''').complexity()

    assert counts.order_by_columns == 1
    assert counts.functions == 2
    assert counts.projections_operations == 0


@pytest.mark.parametrize('projection', ['*', 'id', 'a.id, b.id', 'id, a.id, b.id'])
def test_using_counts_both_source_columns_once(projection):
    counts = Query(f'SELECT {projection} FROM a JOIN b USING (id) ORDER BY id').complexity()
    assert counts.distinct_column_references == 2
    assert counts.joins_equalities == 1


def test_chained_using_counts_each_source_once():
    counts = Query('SELECT id FROM a JOIN b USING (id, name) JOIN c USING (id)').complexity()
    assert counts.distinct_column_references == 5
    assert counts.joins_equalities == 3


def test_positional_group_by_counts_each_key_once():
    counts = Query('SELECT x + y, z FROM t GROUP BY 1, 2 ORDER BY 1, 2').complexity()
    assert counts.group_by_columns == counts.order_by_columns == 2
    assert counts.distinct_column_references == 3


@pytest.mark.parametrize('sql, expected', [
    ('SELECT x AS z FROM a ORDER BY z', 1),
    ('SELECT x + y AS total FROM a GROUP BY total ORDER BY total', 2),
    ('SELECT SUM(x) AS total FROM a HAVING total > 1 ORDER BY total', 1),
    ('SELECT 1 AS constant_value ORDER BY constant_value', 0),
    ('SELECT x AS "Label" FROM a ORDER BY "Label"', 1),
    ('SELECT x AS z FROM a ORDER BY a.z', 2),
    ('SELECT x AS z FROM a WHERE z > 1 ORDER BY z', 2),
])
def test_output_aliases_do_not_add_source_columns(sql, expected):
    assert Query(sql).complexity().distinct_column_references == expected


@pytest.mark.parametrize('operator, equalities, inequalities', [
    ('=', 1, 0), ('IS NOT DISTINCT FROM', 1, 0),
    ('<>', 0, 1), ('!=', 0, 1), ('IS DISTINCT FROM', 0, 1),
    ('<', 0, 1), ('<=', 0, 1), ('>', 0, 1), ('>=', 0, 1),
])
def test_having_comparisons(operator, equalities, inequalities):
    counts = Query(f'SELECT COUNT(*) FROM t HAVING COUNT(*) {operator} 2').complexity()
    assert counts.having_equalities == equalities
    assert counts.having_inequalities == inequalities
    assert counts.where_equalities == counts.where_inequalities == 0


def test_having_comparisons_across_branches():
    counts = Query('''
        SELECT x FROM a WHERE x = 1 GROUP BY x HAVING COUNT(*) = 2 OR SUM(y) > 3
        UNION ALL
        SELECT x FROM b GROUP BY x HAVING MIN(y) <> 0 AND MAX(y) = 5
    ''').complexity()
    assert counts.having_equalities == counts.having_inequalities == 2
    assert counts.having_and_or == 2
    assert counts.where_equalities == 1
