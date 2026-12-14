from .set_operation import SetOperation, count_key_columns
from ..query_complexity import QueryComplexity, ReferenceCounts
from .. import extractors
from ..tokenized_sql import TokenizedSQL
from ..typechecking import get_type, rewrite_expression
from ... import util
from ...catalog import Catalog, Table, ConstraintColumn, Constraint, ConstraintType
from ...dialects import Dialect

import sqlglot
import sqlglot.errors
from sqlglot import exp
import re
from copy import deepcopy
from typing import Iterable


class Select(SetOperation, TokenizedSQL):
    '''Represents a single SQL SELECT statement.'''

    def __init__(self,
                 query: str,
                 *,
                 catalog: Catalog = Catalog(),
                 search_path: str = 'public',
                 dialect: Dialect | None = None,
                 parent_query: 'Select | None' = None,
                 subquery_clause: str | None = None,
                 visible_parent_tables: list[Table] | None = None,
        ) -> None:
        '''
        Initializes a SelectStatement object.

        Args:
            query (str): The SQL query string to tokenize.
            catalog_db (Catalog): The database catalog for resolving table and column names.
            catalog_query (Catalog): The query-specific catalog for resolving table and column names.
            search_path (str): The search path for schema resolution.
            parent (TokenizedSQL | None): The parent TokenizedSQL object if this is a subquery.
        '''

        SetOperation.__init__(self, query, parent_query=parent_query, dialect=dialect)
        TokenizedSQL.__init__(self, query)

        self.catalog = catalog
        '''Catalog representing tables that can be referenced in this query.'''

        self.visible_parent_tables = deepcopy(visible_parent_tables) if visible_parent_tables is not None else []
        '''Tables from outer scopes that are visible for correlated references in this query.'''
        
        self.search_path = search_path
        self.subquery_clause = subquery_clause

        # Initialize cached properties
        self._subqueries: list[tuple[Select, str, int]] | None = None
        self._referenced_tables: list[Table] | None = None
        self._lateral_scopes: list[list[Table]] = []
        self._local_table_count = 0
        self._all_constraints: list[Constraint] | None = None
        self._output_table: Table | None = None # half-computed output table, missing constraints
        self._output: Table | None = None       # fully computed output table with constraints

        try:
            self.ast = sqlglot.parse_one(self.sql, dialect=self.dialect.get_sqlglot_dialect() if self.dialect else None)
        except sqlglot.errors.ParseError:
            self.ast = None  # Empty expression on parse error

        if self.ast is not None:
            try:
                self.typed_ast = rewrite_expression(deepcopy(self.ast), self.catalog, search_path=self.search_path)
            except sqlglot.errors.OptimizeError:
                self.typed_ast = None
        else:
            self.typed_ast = None        
        
    # region Auxiliary
    def _add_tables_to_catalog(self, catalog: Catalog, tables: Iterable[Table]) -> None:
        '''Adds visible tables to a catalog for correlated subquery resolution.'''
        for table in tables:
            if not catalog.has_table(search_path=table.schema_name, table_name=table.name):
                catalog.get_schema(table.schema_name)[table.name] = deepcopy(table)

    def _resolve_from_expression(self, expr: exp.Expr, visible_tables: list[Table]) -> Table | None:
        '''Resolves a FROM/JOIN expression into the table it contributes to this query scope.'''
        lateral = isinstance(expr, exp.Lateral)
        source = expr.this if lateral else expr
        if isinstance(source, exp.Subquery):
            scope = visible_tables if lateral else self.visible_parent_tables
            updated_catalog = self.catalog.copy()
            self._add_tables_to_catalog(updated_catalog, scope)
            subquery = Select(
                source.this.sql(),
                catalog=updated_catalog,
                search_path=self.search_path,
                dialect=self.dialect,
                parent_query=self,
                visible_parent_tables=scope,
            )
            output = subquery.output
            output.name = util.ast.subquery.get_name(expr)
            alias = expr.args.get('alias')
            if alias:
                for column, identifier in zip(output.columns, alias.args.get('columns') or []):
                    column.name = identifier.name if identifier.quoted else identifier.name.lower()
            return output

        if lateral and isinstance(source, exp.Identifier):
            # A stripped LATERAL subquery retains its wrapper and outer alias.
            source = exp.Table(this=source.copy())
            source.set('alias', expr.args.get('alias').copy() if expr.args.get('alias') else None)
            expr = source

        if isinstance(expr, exp.Table):
            schema_name = util.ast.table.get_schema(expr) or self.search_path
            table_name_in = util.ast.table.get_real_name(expr)
            table_name_out = util.ast.table.get_name(expr)

            if self.catalog.has_table(search_path=schema_name, table_name=table_name_in):
                table_in = self.catalog.get_table(schema_name, table_name_in)
                table = deepcopy(table_in)
                table.name = table_name_out
                return table

            # If the table is not found in the catalog, create a placeholder Table object with the given name and schema.
            table = Table(name=table_name_in, schema_name=schema_name)
            table.name = table_name_out
            return table

        return None

    def _get_referenced_tables(self) -> list[Table]:
        """Resolve local sources in order, recording each lateral input scope."""
        if not self.ast:
            return []

        sources = []
        from_expr = self.ast.args.get('from_')
        if from_expr:
            sources.append(from_expr.this)
        sources.extend(join.this for join in self.ast.args.get('joins', []))

        local: list[Table] = []
        for source in sources:
            # Local aliases take precedence over names inherited from outer levels.
            visible = local + [outer for outer in self.visible_parent_tables
                               if not any(t.name == outer.name for t in local)]
            if isinstance(source, exp.Lateral) and isinstance(source.this, exp.Subquery):
                self._lateral_scopes.append(visible)
            table = self._resolve_from_expression(source, visible)
            if table is not None:
                local.append(table)
        return local

    def _get_output_table(self) -> Table:
        '''
        Returns a Table object representing the output of this SELECT query.
        Constraints are not yet computed.
        '''

        if self._output_table is None:
            result = Table('', schema_name=self.search_path)
            if not self.typed_ast:
                self._output_table = result
                return self._output_table

            anonymous_counter = 1

            # ----------------------------------------------------------------------
            # Helper functions
            # ----------------------------------------------------------------------

            def get_anonymous_column_name() -> str:
                '''Generates a unique anonymous column name.'''
                nonlocal anonymous_counter
                name = f'?column_{anonymous_counter}?'
                anonymous_counter += 1
                return name

            def add_star() -> None:
                '''Expand SELECT * over local sources only.'''
                for idx, table in enumerate(self.referenced_tables[:self._local_table_count]):
                    for col in table.columns:
                        result.add_column(
                            name=col.name,
                            table_idx=idx,
                            column_type=col.column_type,
                            is_nullable=col.is_nullable,
                            is_constant=col.is_constant,
                            is_star=True,
                        )

            def add_source_column(column: exp.Column, name: str, table_idx: int | None) -> None:
                # A separately parsed correlated SELECT has no local FROM entry
                # for its parent columns, so SQLGlot may leave the type unknown.
                real_name = util.ast.column.get_real_name(column)
                if table_idx is not None and column.type.this == exp.DataType.Type.UNKNOWN:
                    source = self.referenced_tables[table_idx]
                    if source.has_column(real_name):
                        original = source[real_name]
                        result.add_column(
                            name=name, real_name=real_name, table_idx=table_idx,
                            column_type=original.column_type, is_nullable=original.is_nullable,
                            is_constant=original.is_constant,
                        )
                        return
                res_type = get_type(column, catalog=self.catalog, search_path=self.search_path)
                result.add_column(
                    name=name, real_name=real_name, table_idx=table_idx,
                    column_type=res_type.data_type_str, is_nullable=res_type.nullable,
                    is_constant=res_type.constant,
                )

            def add_alias(column: exp.Alias) -> None:
                '''Add an expression with an explicit alias (e.g. SELECT expr AS alias).'''
                alias = column.args['alias']
                name = alias.this if alias.quoted else alias.this.lower()
                real_name = None

                if isinstance(column.this, exp.Column):
                    add_source_column(column.this, name, self.get_table_idx_for_column(column.this))
                    return
                elif isinstance(column.this, exp.Subquery):
                    # If the aliased expression is a subquery, resolve its output columns
                    subq = Select(util.sql.remove_parentheses(column.this.sql()), catalog=self.catalog, search_path=self.search_path)
                    if subq.output.columns:
                        real_name = subq.output.columns[0].name
                        table_idx = None  # Subquery outputs don't have a direct table index
                    else:
                        real_name = None
                        table_idx = None
                elif isinstance(column.this, exp.Func):
                    # If the aliased expression is a function, use the function name as the real name
                    real_name = f'_{util.ast.function.get_name(column.this)}'
                    table_idx = None
                else:
                    table_idx = None
                res_type = get_type(column.this, catalog=self.catalog, search_path=self.search_path)

                result.add_column(
                    name=name,
                    real_name=real_name,
                    table_idx=table_idx,
                    column_type=res_type.data_type_str,
                    is_nullable=res_type.nullable,
                    is_constant=res_type.constant
                )

            def add_table_star(column: exp.Column) -> None:
                '''Add all columns from a specific table (SELECT table.*).'''
                table_name = util.ast.column.get_table(column)
                table = next((t for t in self.referenced_tables if t.name == table_name), None)
                if table:
                    for col in table.columns:
                        res_type = get_type(col, catalog=self.catalog, search_path=self.search_path)

                        result.add_column(
                            name=col.name,
                            table_idx=self.referenced_tables.index(table),
                            column_type=res_type.data_type_str,
                            is_nullable=res_type.nullable,
                            is_constant=res_type.constant,
                            is_star=True,
                        )

            def add_column(column: exp.Column) -> None:
                '''Add a column reference (SELECT column or table.column).'''
                col_name = column.alias_or_name
                name = col_name if column.this.quoted else col_name.lower()
                add_source_column(column, name, self.get_table_idx_for_column(column))

            def add_subquery(column: exp.Subquery) -> None:
                '''Add a column derived from a subquery expression (SELECT (SELECT ...)).'''
                subq = Select(util.sql.remove_parentheses(column.sql()), catalog=self.catalog, search_path=self.search_path)
                
                # Add the first column of the subquery's output
                if subq.output.columns:
                    first_col = subq.output.columns[0]
                    res_type = get_type(first_col, catalog=self.catalog, search_path=self.search_path)

                    result.add_column(
                        name=first_col.name,
                        real_name=first_col.real_name,
                        column_type=res_type.data_type_str,
                        is_nullable=res_type.nullable,
                        is_constant=res_type.constant
                    )
                else:
                    result.add_column(name=get_anonymous_column_name(), column_type='None')

            def add_literal(column: exp.Expr) -> None:
                '''Add a literal or computed expression as a pseudo-column (e.g. SELECT 1, SELECT a+b).'''
                res_type = get_type(column, catalog=self.catalog, search_path=self.search_path)

                result.add_column(
                    name=get_anonymous_column_name(),
                    column_type=res_type.data_type_str,
                    is_nullable=res_type.nullable,
                    is_constant=res_type.constant
                )

            def add_function(column: exp.Func) -> None:
                '''Add a function output column (e.g. SELECT MAX(col)).'''
                res_type = get_type(column, catalog=self.catalog, search_path=self.search_path)

                result.add_column(
                    name=get_anonymous_column_name(),
                    column_type=res_type.data_type_str,
                    is_nullable=res_type.nullable,
                    is_constant=res_type.constant
                )

            # ----------------------------------------------------------------------
            # Main column extraction loop
            # ----------------------------------------------------------------------

            for expr in self.typed_ast.expressions:
                if isinstance(expr, exp.Star):
                    add_star()
                elif isinstance(expr, exp.Alias):
                    add_alias(expr)
                elif isinstance(expr, exp.Column):
                    # Handle SELECT table.* separately
                    if isinstance(expr.this, exp.Star):
                        add_table_star(expr)
                    else:
                        add_column(expr)
                elif isinstance(expr, exp.Subquery):
                    add_subquery(expr)
                elif isinstance(expr, exp.Literal):
                    add_literal(expr)
                elif isinstance(expr, exp.Func):
                    add_function(expr)
                else:
                    add_literal(expr)  # fallback for other expressions
                
            self._output_table = result

        return self._output_table
    # endregion

    def get_table_idx_for_column(self, column: exp.Column) -> int | None:
        '''Returns the index of the table that contains the given column.'''

        table_name = util.ast.column.get_table(column)
        col_name = column.alias_or_name
        name = col_name if column.this.quoted else col_name.lower()

        # Resolve which table this column belongs to
        if table_name:
            schema = util.ast.column.get_schema(column)
            table_idx = next((i for i, t in enumerate(self.referenced_tables)
                              if t.name == table_name and (schema is None or t.schema_name == schema)), None)
        else:
            table_idx = next((i for i, t in enumerate(self.referenced_tables)
                            if any(c.name == name for c in t.columns)), None)
        
        return table_idx

    def get_table_idx(self, table_name: str) -> int | None:
        '''Returns the index of the table with the given name in the referenced tables.'''
        for idx, table in enumerate(self.referenced_tables):
            if table.name == table_name:
                return idx
        return None
    
    # region Stripping
    def strip_filters(self) -> 'Select':
        '''Returns the SQL query with all FILTER(...) clauses removed.'''
        stripped_sql = extractors.strip_filters(self.sql)

        return Select(stripped_sql, catalog=self.catalog, search_path=self.search_path, parent_query=self.parent_query)

    def strip(self, text: str, replacement: str) -> 'Select':
        '''Returns the SQL query with all occurrences of the given text removed (replaced by a placeholder).'''

        stripped_sql = self.sql.replace(text, replacement)

        return Select(stripped_sql, catalog=self.catalog, search_path=self.search_path, parent_query=self.parent_query, visible_parent_tables=self.visible_parent_tables)

    def strip_subqueries(self, replacement: str = 'NULL', *, min_depth: int = 0) -> 'Select':
        '''Returns the SQL query with all subqueries removed (replaced by a context-aware placeholder).'''

        stripped_sql = self.sql

        subquery_sqls = extractors.extract_subqueries_tokens(self.sql)

        counter = 1
        for subquery_sql, clause, depth in subquery_sqls:
            if depth < min_depth:
                continue

            repl = replacement  # default safe fallback

            clause_upper = (clause or '').upper()

            if 'FROM' in clause_upper or 'JOIN' in clause_upper:
                repl = f'__subq{counter}'
                counter += 1
            elif clause_upper in ('WHERE', 'HAVING', 'ON', 'SELECT', 'COMPARISON'):
                repl = replacement
            elif clause_upper in ('IN', 'EXISTS'):
                repl = f'({replacement})'
            elif clause_upper in ('ANY', 'ALL', 'ALL/ANY'):
                repl = f'(SELECT {replacement})'

            escaped = re.escape(subquery_sql)
            pattern = rf'\(\s*{escaped}\s*\)'

            # NOTE: replacements are surrounded by spaces to avoid accidental concatenation with adjacent tokens.

            # Replace the parentheses and enclosed subquery entirely
            stripped_sql, n = re.subn(pattern, f' {repl} ', stripped_sql, count=1)

            # Fallback: if not found with parentheses, remove raw subquery text
            if n == 0:
                stripped_sql = re.sub(escaped, f' {repl} ', stripped_sql, count=1)

        return Select(stripped_sql, catalog=self.catalog, search_path=self.search_path, parent_query=self.parent_query, visible_parent_tables=self.visible_parent_tables)
    # endregion

    # region Joins
    def _join_tables(self, condition: exp.Expr) -> tuple[int, int] | None:
        """Each side of a join comparison must resolve to one distinct table reference."""
        if not isinstance(condition, exp.Predicate) or not isinstance(condition, exp.Binary):
            return None
        if condition.find(exp.Query, exp.Or):
            return None

        def operand_table(operand: exp.Expr) -> int | None:
            tables = {self.get_table_idx_for_column(col) for col in operand.find_all(exp.Column)}
            return tables.pop() if len(tables) == 1 else None

        left = operand_table(condition.this)
        right = operand_table(condition.expression)
        if left is None or right is None or left == right:
            return None
        return left, right

    def _condition_groups(self) -> Iterable[tuple[list[exp.Expr], list[exp.Expr]]]:
        """Keep each ON and WHERE separate so connectors never span clauses."""
        if not self.ast:
            return
        clauses = [join.args.get('on') for join in self.ast.args.get('joins', [])]
        clauses.append(self.where)
        for clause in clauses:
            if clause is None:
                continue
            joins: list[exp.Expr] = []
            filters: list[exp.Expr] = []
            # Distributing OR over AND duplicates comparisons and arithmetic.
            clause = clause.unnest()
            pending = [clause]
            while pending:
                condition = pending.pop().unnest()
                if isinstance(condition, exp.And):
                    pending.extend((condition.expression, condition.this))
                    continue
                target = joins if self._join_tables(condition) else filters
                target.append(condition)
            yield joins, filters

    def get_join_conditions(self) -> list[exp.Expr]:
        """Return cross-table comparisons from ON and WHERE."""
        return [condition for joins, _ in self._condition_groups() for condition in joins]

    def get_where_conditions(self) -> list[exp.Expr]:
        """Return remaining filters from ON and WHERE, including whole disjunctions."""
        return [condition for _, filters in self._condition_groups() for condition in filters]

    def get_join_equalities(self) -> list[tuple[exp.Column, exp.Column]]:
        """Return direct column equalities between distinct table references."""
        return [
            (condition.this, condition.expression)
            for condition in self.get_join_conditions()
            if isinstance(condition, exp.EQ)
            and isinstance(condition.this, exp.Column)
            and isinstance(condition.expression, exp.Column)
        ]

    def get_left_tables(self, table_name: str) -> list[Table]:
        '''Returns the tables to the left of the given table alias in FROM/JOIN order.'''
        for idx, table in enumerate(self.referenced_tables):
            if table.name == table_name:
                return self.referenced_tables[:idx]
        return []
    
    def get_natural_join_equalities(self) -> dict[str, set[int]]:
        '''Returns a list of equivalent column pairs for natural joins, represented as a dictionary mapping column names to sets of table indices.'''

        result: dict[str, set[int]] = {}

        if not self.ast:
            return result
        
        left_table = self.ast.args.get('from_')
        if not left_table:
            return result
        
        left_table = self._resolve_from_expression(left_table.this, self.visible_parent_tables)
        left_tables = [left_table] if left_table else []

        for join in self.ast.args.get('joins', []):
            right_table = self._resolve_from_expression(join.this, self.visible_parent_tables)
            if not right_table:
                continue
            
            method = (join.args.get('method') or '').upper()
            if method != 'NATURAL':
                # not a NATURAL JOIN, so we don't need to compute natural join equalities, but we still need to update the left_tables dictionary for subsequent joins
                left_tables.append(right_table)
                continue

            right_table_idx = self.get_table_idx(right_table.name)
            if right_table_idx is None:
                continue

            for right_column in right_table.columns:
                for left_table in left_tables:
                    left_table_idx = self.get_table_idx(left_table.name)
                    if left_table_idx is None:
                        continue

                    for left_column in left_table.columns:
                        if left_column.name == right_column.name:
                            if left_column.name not in result:
                                result[left_column.name] = {left_table_idx, right_table_idx}
                            else:
                                result[left_column.name].update({left_table_idx, right_table_idx})

            left_tables.append(right_table)
            
        return result
    # endregion

    # region Properties


    @property
    def is_select_all(self):
        '''Returns True if the main query is a SELECT * query.'''
        return util.tokens.is_select_all(self.tokens)
    
    # NOTE: should this return a SetOp? What if the subquery is a UNION?
    @property
    def subqueries(self) -> list[tuple['Select', str, int]]:
        '''
            Returns a list of subqueries as Select objects.
        
            Returns:
                list[tuple[Select, str, int]]: A list of tuples containing subquery Select objects, their associated clause, and nesting depth.
        '''
        if self._subqueries is None:
            self._subqueries = []
            subquery_sqls = extractors.extract_subqueries_tokens(self.sql)
            if not subquery_sqls:
                return self._subqueries
            parent_tables = self.referenced_tables
            lateral_scopes = iter(self._lateral_scopes)

            for subquery_sql, clause, depth in subquery_sqls:
                if depth != 1:
                    # Each child resolves its own nested scopes below.
                    continue
                updated_catalog = self.catalog.copy()
                if 'LATERAL' in clause:
                    visible_tables = next(lateral_scopes, [])
                elif 'TABLE_EXPRESSION' in clause:
                    visible_tables = self.visible_parent_tables
                else:
                    visible_tables = parent_tables

                self._add_tables_to_catalog(updated_catalog, visible_tables)
                subquery = Select(
                    subquery_sql,
                    catalog=updated_catalog,
                    search_path=self.search_path,
                    parent_query=self,
                    visible_parent_tables=visible_tables,
                    dialect=self.dialect,
                    subquery_clause=clause
                )
                self._subqueries.append((subquery, clause, depth))
                self._subqueries.extend(
                    (child, context, level + 1) for child, context, level in subquery.subqueries
                )
    
        return self._subqueries

    @property
    def distinct(self) -> bool:
        '''Returns True if the main query has a DISTINCT clause.'''
        if self.ast and self.ast.args.get('distinct', False):
            return True
        return False
    
    @property
    def referenced_tables(self) -> list[Table]:
        if self._referenced_tables is None:
            self._referenced_tables = self._get_referenced_tables()
            self._local_table_count = len(self._referenced_tables)
            for table in self.visible_parent_tables:
                if not any(t.name == table.name and t.schema_name == table.schema_name for t in self._referenced_tables):
                    self._referenced_tables.append(deepcopy(table))
        
        return self._referenced_tables
    
    @property
    def all_constraints(self) -> list[Constraint]:
        '''
        Merge unique constraints from all referenced tables.
        When multiple tables are joined, constraints are combined
        by unioning column sets across participating tables.
        '''
        if self._all_constraints is None:
            self._all_constraints = []

            tables = self.referenced_tables
            if not tables:
                return self._all_constraints

            all_constraints = [t.unique_constraints for t in tables]
            
            # Assign base table index
            for constraint in all_constraints[0]:
                c = Constraint()
                self._all_constraints.append(c)
                
                for constraint_column in constraint.columns:
                    c.columns.add(ConstraintColumn(constraint_column.name, table_idx=0))


            # Combine constraints across tables (Cartesian merge)
            for table_idx, constraints in enumerate(all_constraints[1:], start=1):
                merged: list[Constraint] = []

                for c1 in self._all_constraints:
                    for c2 in constraints:
                        c = Constraint()

                        for constraint_column in c2.columns:
                            c.columns.add(ConstraintColumn(constraint_column.name, table_idx=table_idx))
                        merged.append(Constraint(c1.columns.union(c.columns)))

                self._all_constraints = merged

            # If DISTINCT is present, the entire output is unique
            if self.distinct:
                uc_cols = { ConstraintColumn(col.name, col.table_idx) for col in self._get_output_table().columns }
                self._all_constraints.append(Constraint(uc_cols, constraint_type=ConstraintType.DISTINCT))

            # If GROUP BY is present, treat grouped columns as unique.
            if self.group_by:
                group_by_cols: set[ConstraintColumn] = set()
                for col in self.group_by:
                    if isinstance(col, exp.Column):
                        col_name = util.ast.column.get_real_name(col)

                        # Resolve which table this column belongs to
                        # Preserve unresolved sources, just as projected columns do.
                        table_idx = self.get_table_idx_for_column(col)
                        
                        group_by_cols.add(ConstraintColumn(col_name, table_idx))
                # Add GROUP BY constraint
                self._all_constraints.append(Constraint(group_by_cols, constraint_type=ConstraintType.GROUP_BY))

        return self._all_constraints

    @property
    def output(self) -> Table:
        '''
        Returns a Table object representing the output of this SELECT query.
        It includes inferred columns (name, type, nullability, constancy)
        and merged unique constraints from referenced tables.
        '''
        if self._output is None:
            result = self._get_output_table()
            
            def build_equality_groups(equalities: list[tuple[ConstraintColumn, ConstraintColumn]]) -> list[set[ConstraintColumn]]:
                '''Given a list of equality pairs, return transitive closure groups.'''
                parent = {}

                def find(x):
                    while parent[x] != x:
                        parent[x] = parent[parent[x]]
                        x = parent[x]
                    return x

                def union(x, y):
                    rx, ry = find(x), find(y)
                    if rx != ry:
                        parent[ry] = rx

                # Initialize all columns
                for l, r in equalities:
                    parent.setdefault(l, l)
                    parent.setdefault(r, r)

                # Union connected columns
                for l, r in equalities:
                    union(l, r)

                # Group by representative
                groups = {}
                for col in parent:
                    root = find(col)
                    groups.setdefault(root, set()).add(col)

                return list(groups.values())

            def filter_valid_constraints() -> list[Constraint]:
                constraints: list[Constraint] = []
                all_constraints = self.all_constraints

                equalities = self.get_join_equalities()
                if equalities:
                    def resolve(col):
                        col_name = util.ast.column.get_real_name(col)
                        table_idx = self.get_table_idx_for_column(col)
                        
                        return ConstraintColumn(col_name, table_idx)
                    
                    # Separate DISTINCT/GROUP BY constraints to avoid merging them with join equalities
                    other_constraints = [c for c in all_constraints if c.constraint_type not in (ConstraintType.UNIQUE, ConstraintType.PRIMARY_KEY)]
                    all_constraints = [c for c in all_constraints if c.constraint_type in (ConstraintType.UNIQUE, ConstraintType.PRIMARY_KEY)]
                    
                    # Normalize all equalities as UniqueConstraintColumns
                    uc_equalities = [(resolve(left_col), resolve(right_col)) for left_col, right_col in equalities]

                    # Compute transitive closure (equivalence classes)
                    equality_groups = build_equality_groups(uc_equalities)

                    # For each constraint, if it contains any member of a group, extend it with the others
                    new_constraints: list[Constraint] = []
                    
                    for constraint in all_constraints:
                        expanded_columns = set(constraint.columns)
                        for group in equality_groups:
                            if not expanded_columns.isdisjoint(group):
                                expanded_columns |= group
                        new_constraints.append(Constraint(expanded_columns))
                    all_constraints = new_constraints

                    # Merge overlapping sets
                    new_constraints: list[Constraint] = []
                    for equality_group in equality_groups:
                        for col in equality_group:
                            for constraint in all_constraints:
                                if equality_group.isdisjoint(constraint.columns):
                                    continue

                                # For each column in the equality group, create a new constraint with all equivalences replaced by that column
                                new_constraints.append(Constraint(constraint.columns - equality_group | { col }))

                    all_constraints = new_constraints + other_constraints

                # Keep only constraints that are valid for the output columns
                for unique_constraint in all_constraints:
                    valid = all(
                        any(output_column.table_idx == constraint_column.table_idx and output_column.name == constraint_column.name
                            for output_column in result.columns)
                        for constraint_column in unique_constraint.columns
                    )
                    if valid:
                        constraints.append(unique_constraint)

                return constraints

            # ----------------------------------------------------------------------
            # Merge and attach unique constraints
            # ----------------------------------------------------------------------

            result.unique_constraints = filter_valid_constraints()
            self._output = result

        return self._output
    
    @property
    def where(self) -> exp.Expr | None:
        if not self.ast:
            return None
        where = self.ast.args.get('where')
        if not where:
            return None
        
        return where.this

    @property
    def group_by(self) -> list[exp.Expr]:
        if not self.ast:
            return []
        group = self.ast.args.get('group')
        if not group:
            return []
        
        return group.expressions

    @property
    def having(self) -> exp.Expr | None:
        if not self.ast:
            return None
        having = self.ast.args.get('having')
        if not having:
            return None
        
        return having.this
    
    @property
    def order_by(self) -> list[exp.Expr]:
        if not self.ast:
            return []
        order = self.ast.args.get('order')
        if not order:
            return []

        return order.expressions

    @property
    def limit(self) -> int | None:
        if not self.ast:
            return None
        limit_exp = self.ast.args.get('limit')
        if not limit_exp:
            return None
        try:
            return int(limit_exp.expression.this)
        except ValueError:
            return None
        
    @property
    def offset(self) -> int | None:
        if not self.ast:
            return None
        offset_exp = self.ast.args.get('offset')
        if not offset_exp:
            return None
        try:
            return int(offset_exp.expression.this)
        except ValueError:
            return None
        
    @property
    def main_selects(self) -> list['Select']:
        return [self]
    
    @property
    def selects(self) -> list['Select']:
        result: list['Select'] = [self]
        for subquery, _, depth in self.subqueries:
            if depth == 1:
                result.extend(subquery.selects)
        return result

    # endregion

    # region Methods
    def print_tree(self, pre: str = '') -> None:
        if self.parsed:
            self.parsed._pprint_tree(_pre=pre)

    def __repr__(self, pre: str = '') -> str:
        stripped_sql = ' '.join(self.sql.split())
        if len(stripped_sql) > 80:
            stripped_sql = stripped_sql[:77] + '...'

        ast_status = '' if self.ast else ' [AST not parsed]'
        output_columns = f'Output columns: {len(self.output.columns)}'

        return f'{pre}{self.__class__.__name__}("{stripped_sql}" | {output_columns}{ast_status})'
    
    def _count_new_columns(self, identities: list[tuple[str, str, str]], seen: ReferenceCounts) -> int:
        """Count source columns once, including implicit references in USING."""
        if not self.ast:
            return 0

        def identifier_name(identifier: exp.Identifier) -> str:
            return identifier.name if identifier.quoted else identifier.name.lower()

        before = len(seen.columns)
        merged = set()
        for right, join in enumerate(self.ast.args.get('joins', []), start=1):
            for identifier in join.args.get('using') or []:
                name = identifier_name(identifier)
                if name not in merged:
                    # Resolve the left input from the catalog when available.
                    # Without a schema, use the preceding source.
                    left = next((i for i, table in enumerate(self.referenced_tables[:right])
                                 if table.has_column(name)), right - 1)
                    seen.columns.add((identities[left], name))
                    merged.add(name)
                seen.columns.add((identities[right], name))

        aliases = {
            identifier_name(item.args['alias']) for item in self.ast.expressions
            if isinstance(item, exp.Alias)
        }
        for col in self.ast.find_all(exp.Column):
            if col.is_star:
                continue
            name = util.ast.column.get_real_name(col)
            if not col.table:
                if name in merged:
                    continue
                if name in aliases:
                    clause = col.find_ancestor(exp.Order, exp.Group, exp.Having, exp.Qualify)
                    if clause is not None and clause.parent is self.ast:
                        # The projection already contributes its source references.
                        continue
            index = self.get_table_idx_for_column(col)
            if index is None and not col.table and len(identities) == 1:
                index = 0
            if index is not None and index < len(identities):
                source_key = identities[index]
            else:
                source_key = (col.catalog, col.db or self.search_path, col.table)
            seen.columns.add((source_key, name))
        return len(seen.columns) - before

    def complexity(self, *, _seen: ReferenceCounts | None = None) -> QueryComplexity | None:
        direct_subqueries = [subquery for subquery, _, depth in self.subqueries if depth == 1]
        max_subquery_depth = max((depth for _, _, depth in self.subqueries), default=0)

        stripped = self.strip_subqueries()
        
        if not stripped.ast:
            return None

        function_counts = util.ast.count_functions(stripped.ast)
        functions = function_counts.other + function_counts.cast
        aggregation_functions = function_counts.aggregation
        window_functions = function_counts.window

        if _seen is None:
            _seen = ReferenceCounts()
        # Count only new identities so summing branches preserves global distinctness.
        source_ast = self.ast or stripped.ast
        sources = []
        from_clause = source_ast.args.get('from_')
        if from_clause:
            sources.append(from_clause.this)
        sources.extend(join.this for join in source_ast.args.get('joins', []))
        identities = [
            util.ast.table.identity(source, stripped.search_path)
            if isinstance(source, exp.Table) and isinstance(source.this, exp.Identifier)
            else ('', str(id(self)), str(position))
            for position, source in enumerate(sources)
        ]
        new_tables = len(set(identities) - _seen.tables)
        _seen.tables.update(identities)
        distinct_columns = stripped._count_new_columns(identities, _seen)

        projection_stars = sum(col.is_star for col in stripped.ast.expressions)
        projections = len(stripped.ast.expressions) - projection_stars
        projection_operations_counts = sum(util.ast.count_functions(col).arithmetic for col in stripped.ast.expressions)

        table_references = len(sources)
        groups = list(stripped._condition_groups())
        pairs = {
            pair for conditions, _ in groups for condition in conditions
            if (pair := stripped._join_tables(condition)) is not None
        }
        joins = util.ast.count_joins(stripped.ast, pairs, stripped.search_path)

        def condition_counts(clauses: Iterable[list[exp.Expr]]) -> tuple[int, int, int, int]:
            connectors = arithmetic = equalities = inequalities = 0
            for conditions in clauses:
                # Restore only the ANDs removed by splitting this clause into conjuncts.
                connectors += max(0, len(conditions) - 1)
                for condition in conditions:
                    counts = util.ast.count_functions(condition)
                    connectors += counts.connector
                    arithmetic += counts.arithmetic
                    equalities += sum(1 for _ in condition.find_all(exp.EQ, exp.NullSafeEQ))
                    inequalities += sum(1 for _ in condition.find_all(exp.NEQ, exp.NullSafeNEQ, exp.LT, exp.LTE, exp.GT, exp.GTE))
            return connectors, arithmetic, equalities, inequalities

        join_and_or, join_arithmetic_operations, join_equalities, join_inequalities = condition_counts(
            conditions for conditions, _ in groups
        )
        where_and_or, where_arithmetic_operations, where_equalities, where_inequalities = condition_counts(
            conditions for _, conditions in groups
        )
        join_equalities += sum(len(join.args.get('using') or []) for join in stripped.ast.args.get('joins', []))
        from_subqueries = sum(
            depth == 1 and clause.partition(' - ')[0].endswith(('FROM', 'JOIN'))
            for _, clause, depth in self.subqueries
        )

        group_by_columns = count_key_columns(stripped.group_by)
        having = stripped.having
        having_and_or, _, having_equalities, having_inequalities = condition_counts(
            [[having]] if having is not None else []
        )
        order_by_columns = count_key_columns(stripped.order_by)

        result = QueryComplexity(
            ctes=0,             # this is a single SELECT query, so no CTEs are present
            set_operations=0,   # this is a single SELECT query, so no set operations are present
            subqueries=len(direct_subqueries),
            max_subquery_depth=max_subquery_depth,
            functions=functions,
            aggregation_functions=aggregation_functions,
            window_functions=window_functions,
            distinct_column_references=distinct_columns,
            projections=projections,
            projection_stars=projection_stars,
            projections_operations=projection_operations_counts,
            has_distinct=stripped.distinct,
            table_references=table_references,
            distinct_table_references=new_tables,
            join_and_or=join_and_or,
            joins_arithmetic_operations=join_arithmetic_operations,
            joins_equalities=join_equalities,
            joins_inequalities=join_inequalities,
            joins_natural=joins.natural,
            joins_inner=joins.inner,
            joins_outer=joins.outer,
            joins_self=joins.self_joins,
            joins_cross=joins.cross,
            from_subqueries=from_subqueries,
            where_and_or=where_and_or,
            where_arithmetic_operations=where_arithmetic_operations,
            where_equalities=where_equalities,
            where_inequalities=where_inequalities,
            group_by_columns=group_by_columns,
            having_and_or=having_and_or,
            having_equalities=having_equalities,
            having_inequalities=having_inequalities,
            order_by_columns=order_by_columns,
            has_limit=self.limit is not None,
            has_offset=self.offset is not None,
        )

        # Each direct subquery accounts for its own descendants.
        for subquery in direct_subqueries:
            subquery_complexity = subquery.complexity(_seen=_seen)
            if subquery_complexity:
                result += subquery_complexity

        return result
    # endregion
