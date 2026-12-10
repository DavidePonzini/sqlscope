from dataclasses import dataclass

def sum_or_none(a: int | None, b: int | None) -> int | None:
    '''Sums two nullable integers, returning None if both are None.'''
    if a is None and b is None:
        return None
    return (a or 0) + (b or 0)

@dataclass
class QueryComplexity:
    '''
    Represents the structural complexity of a full SQL query.

    Counts include all query levels, including CTE bodies, subqueries, and
    set-operation branches. Distinct references are counted across the full
    query. A has_* flag is true if the clause appears at any query level.
    '''

    def __add__(self, other: 'QueryComplexity') -> 'QueryComplexity':
        return QueryComplexity(
            ctes=self.ctes + other.ctes,
            set_operations=self.set_operations + other.set_operations,
            subqueries=self.subqueries + other.subqueries,
            max_subquery_depth=max(self.max_subquery_depth, other.max_subquery_depth),
            functions=sum_or_none(self.functions, other.functions),
            aggregation_functions=sum_or_none(self.aggregation_functions, other.aggregation_functions),
            window_functions=sum_or_none(self.window_functions, other.window_functions),
            operators=sum_or_none(self.operators, other.operators),
            distinct_column_references=sum_or_none(self.distinct_column_references, other.distinct_column_references),
            projections=self.projections + other.projections,
            projection_stars=sum_or_none(self.projection_stars, other.projection_stars),
            projections_operations=sum_or_none(self.projections_operations, other.projections_operations),
            has_distinct=self.has_distinct or other.has_distinct,
            table_references=self.table_references + other.table_references,
            distinct_table_references=self.distinct_table_references + other.distinct_table_references,
            join_predicates=self.join_predicates + other.join_predicates,
            where_predicates=self.where_predicates + other.where_predicates,
            where_operators=self.where_operators + other.where_operators,
            group_by_columns=self.group_by_columns + other.group_by_columns,
            having_predicates=self.having_predicates + other.having_predicates,
            order_by_columns=self.order_by_columns + other.order_by_columns,
            has_limit=self.has_limit or other.has_limit,
            has_offset=self.has_offset or other.has_offset
        )

    # region: Overall query
    ctes: int
    '''The number of Common Table Expressions (CTEs) in the query.'''

    set_operations: int
    '''The number of set operations (e.g., UNION, INTERSECT, EXCEPT) in the query.'''

    subqueries: int
    '''The number of subqueries in the query.'''

    max_subquery_depth: int
    '''The maximum number of nested subquery levels, or zero when there are no subqueries.'''

    functions: int | None
    '''The number of functions used in the query.'''

    aggregation_functions: int | None
    '''The number of aggregation functions used in the query.'''

    window_functions: int | None
    '''The number of window functions used in the query.'''

    operators: int | None
    '''The number of comparison, unary, and other binary operators across the query, excluding AND and OR.'''

    distinct_column_references: int | None
    '''The number of distinct column references in the query.'''
    # endregion

    # region: SELECT
    projections: int
    '''The number of explicitly projected columns across the query.'''

    projection_stars: int | None
    '''The number of SELECT-list items that are * or table.* across the query.'''

    projections_operations: int | None
    '''The number of operations (e.g., functions, expressions) in the projections of the query.'''

    has_distinct: bool
    '''Indicates whether the query has a DISTINCT clause anywhere.'''
    # endregion

    # region: FROM
    table_references: int
    '''The number of table references in the query.'''

    distinct_table_references: int
    '''The number of distinct table references in the query.'''

    join_predicates: int
    '''The number of AND and OR connectors across all JOIN conditions.'''
    # endregion

    # region: WHERE
    where_predicates: int
    '''The number of AND and OR connectors across all WHERE clauses.'''

    where_operators: int
    '''The number of comparison, unary, and other binary operators across all WHERE clauses, excluding AND and OR.'''
    # endregion

    # region: GROUP BY
    group_by_columns: int
    '''The number of columns across all GROUP BY clauses in the query.'''
    # endregion

    # region: HAVING
    having_predicates: int
    '''The number of AND and OR connectors across all HAVING clauses.'''
    # endregion

    # region: ORDER BY
    order_by_columns: int
    '''The number of columns across all ORDER BY clauses in the query.'''
    # endregion

    # region: LIMIT/OFFSET
    has_limit: bool
    '''Indicates whether a LIMIT clause appears anywhere in the query.'''

    has_offset: bool
    '''Indicates whether an OFFSET clause appears anywhere in the query.'''
    # endregion
