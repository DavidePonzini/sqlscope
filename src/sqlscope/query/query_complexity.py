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
            functions=self.functions + other.functions,
            aggregation_functions=self.aggregation_functions + other.aggregation_functions,
            window_functions=self.window_functions + other.window_functions,
            distinct_column_references=self.distinct_column_references + other.distinct_column_references,
            projections=self.projections + other.projections,
            projection_stars=self.projection_stars + other.projection_stars,
            projections_operations=self.projections_operations + other.projections_operations,
            has_distinct=self.has_distinct or other.has_distinct,
            table_references=self.table_references + other.table_references,
            distinct_table_references=self.distinct_table_references + other.distinct_table_references,
            join_and_or=self.join_and_or + other.join_and_or,
            joins_arithmetic_operations=self.joins_arithmetic_operations + other.joins_arithmetic_operations,
            joins_equalities=self.joins_equalities + other.joins_equalities,
            joins_inequalities=self.joins_inequalities + other.joins_inequalities,
            joins_natural=self.joins_natural + other.joins_natural,
            joins_inner=self.joins_inner + other.joins_inner,
            joins_outer=self.joins_outer + other.joins_outer,
            joins_self=self.joins_self + other.joins_self,
            joins_cross=self.joins_cross + other.joins_cross,
            join_subqueries=self.join_subqueries + other.join_subqueries,
            where_and_or=self.where_and_or + other.where_and_or,
            where_arithmetic_operations=self.where_arithmetic_operations + other.where_arithmetic_operations,
            where_equalities=self.where_equalities + other.where_equalities,
            where_inequalities=self.where_inequalities + other.where_inequalities,
            group_by_columns=self.group_by_columns + other.group_by_columns,
            having_and_or=self.having_and_or + other.having_and_or,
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

    functions: int
    '''The number of functions used in the query.'''

    aggregation_functions: int
    '''The number of aggregation functions used in the query.'''

    window_functions: int
    '''The number of window functions used in the query.'''

    distinct_column_references: int
    '''The number of distinct column references in the query.'''
    # endregion

    # region: SELECT
    projections: int
    '''The number of explicitly projected columns across the query.'''

    projection_stars: int
    '''The number of SELECT-list items that are * or table.* across the query.'''

    projections_operations: int
    '''The number of operations (e.g., functions, expressions) in the projections of the query.'''

    has_distinct: bool
    '''Indicates whether the query has a DISTINCT clause anywhere.'''
    # endregion

    # region: FROM
    table_references: int
    '''The number of table references in the query.'''

    distinct_table_references: int
    '''The number of distinct table references in the query.'''

    join_and_or: int
    '''The number of AND and OR connectors across all JOIN conditions.'''

    joins_arithmetic_operations: int
    '''The number of arithmetic operators across all JOIN conditions.'''

    joins_equalities: int
    '''The number of equality operators across all JOIN conditions.'''

    joins_inequalities: int
    '''The number of inequality operators across all JOIN conditions.'''
    
    joins_natural: int
    '''The number of NATURAL JOINs in the query.'''

    joins_inner: int
    '''The number of INNER JOINs in the query.'''

    joins_outer: int
    '''The number of OUTER JOINs in the query.'''

    joins_self: int
    '''The number of SELF JOINs in the query.'''

    joins_cross: int
    '''The number of CROSS JOINs in the query.'''

    join_subqueries: int
    '''The number of subqueries used in JOIN conditions.'''
    # endregion

    # region: WHERE
    where_and_or: int
    '''The number of AND and OR connectors across all WHERE clauses.'''

    where_arithmetic_operations: int
    '''The number of arithmetic operators across all WHERE clauses'''

    where_equalities: int
    '''The number of equality operators across all WHERE clauses.'''

    where_inequalities: int
    '''The number of inequality operators across all WHERE clauses.'''
    # endregion

    # region: GROUP BY
    group_by_columns: int
    '''The number of columns across all GROUP BY clauses in the query.'''
    # endregion

    # region: HAVING
    having_and_or: int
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
