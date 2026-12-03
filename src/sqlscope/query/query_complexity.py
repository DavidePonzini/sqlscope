from dataclasses import dataclass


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
            functions=(self.functions or 0) + (other.functions or 0),
            aggregation_functions=(self.aggregation_functions or 0) + (other.aggregation_functions or 0),
            window_functions=(self.window_functions or 0) + (other.window_functions or 0),
            operators=(self.operators or 0) + (other.operators or 0),
            distinct_column_references=(self.distinct_column_references or 0) + (other.distinct_column_references or 0),
            projections=self.projections + other.projections,
            projections_operations=(self.projections_operations or 0) + (other.projections_operations or 0),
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
    '''The number of projections (i.e., selected columns) in the query.'''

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
