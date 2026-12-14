'''Utility functions for processing SQL ASTs made with sqlglot.'''

from collections import Counter
from dataclasses import dataclass

from . import column, function, subquery, table

import sqlglot.optimizer.normalize
from sqlglot import exp
from copy import deepcopy

def extract_DNF(expr) -> list[exp.Expr]:
    '''Given a boolean expression, extract its Disjunctive Normal Form (DNF)'''
    expr = deepcopy(expr)       # Avoid modifying the original expression

    # Remove outer parentheses
    while isinstance(expr, exp.Paren):
        expr = expr.this

    dnf_expr = sqlglot.optimizer.normalize.normalize(expr, dnf=True)

    if not isinstance(dnf_expr, exp.Or):
        return [dnf_expr]
    
    disjuncts = dnf_expr.flatten()  # list Di (A1 OR A2 OR ... OR Dn)
    
    result: list[exp.Expr] = []
    for disj in disjuncts:
        # Remove outer parentheses from each disjunct
        while isinstance(disj, exp.Paren):
            disj = disj.this
        result.append(disj)

    return result

def extract_CNF(expr) -> list[exp.Expr]:
    '''Given a boolean expression, extract its Conjunctive Normal Form (CNF)'''
    expr = deepcopy(expr)       # Avoid modifying the original expression

    # Remove outer parentheses
    while isinstance(expr, exp.Paren):
        expr = expr.this

    cnf_expr = sqlglot.optimizer.normalize.normalize(expr, dnf=False)

    if not isinstance(cnf_expr, exp.And):
        return [cnf_expr]
    
    conjuncts = cnf_expr.flatten()  # list Ci (A1 AND A2 AND ... AND Cn)

    result: list[exp.Expr] = []
    for conj in conjuncts:
        # Remove outer parentheses from each conjunct
        while isinstance(conj, exp.Paren):
            conj = conj.this
        result.append(conj)

    return result

def extract_column_equalities(expr: exp.Expr) -> list[tuple[exp.Column, exp.Column]]:
    equalities = []
    conjuncts = extract_CNF(expr)
    for conj in conjuncts:
        if isinstance(conj, exp.EQ):
            left = conj.args.get('this')
            right = conj.args.get('expression')
            if isinstance(left, exp.Column) and isinstance(right, exp.Column):
                equalities.append((left, right))
    return equalities

@dataclass
class FunctionCounts:
    aggregation: int = 0
    '''Aggregation functions (COUNT, SUM, AVG, etc.)'''
    connector: int = 0
    '''AND and OR connectors.'''
    predicate: int = 0
    '''Comparison operators (=, !=, >, <, IN, LIKE, IS, BETWEEN)'''
    arithmetic: int = 0
    '''Arithmetic operators (+, -, *, /, &, ^)'''
    window: int = 0
    '''Window functions (OVER (...) wrapper)'''
    cast: int = 0
    '''CAST(x AS y) and x::y'''
    other: int = 0
    '''Other function calls not covered above (e.g., COALESCE, NULLIF, EXTRACT, etc.)'''

    @property
    def total(self) -> int:
        return (
            self.aggregation +
            self.connector +
            self.predicate +
            self.arithmetic +
            self.window +
            self.cast +
            self.other
        )

def count_functions(expr: exp.Expr) -> FunctionCounts:
    # OVER (exp.Window) acts as a wrapper for an exp.Func, so we need to exclude the function call
    #   that OVER applies to from the regular count of functions.
    # We do this by collecting the ids of all Func nodes that are wrapped by a Window node,
    #   and then excluding those ids from the list of all Func nodes.
    window_functions = set()
    for window in expr.find_all(exp.Window):
        function = window.this
        while isinstance(function, (exp.Filter, exp.WithinGroup, exp.IgnoreNulls, exp.RespectNulls)):
            function = function.this
        if isinstance(function, exp.Func):
            window_functions.add(id(function))

    # SQLGlot represents comparisons, connectors, and CORR as binary nodes.
    # Assign each node to its first matching category, from specific to general.
    categories = (
        ('connector', (exp.And, exp.Or)),
        ('predicate', exp.Predicate),
        ('arithmetic', (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.BitwiseAnd, exp.BitwiseXor)),
        ('aggregation', exp.AggFunc),
        ('cast', exp.Cast),
        ('other', exp.Func),
    )
    counts = dict.fromkeys((category for category, _ in categories), 0)
    for node in expr.walk():
        # SQLGlot represents each WHEN branch as an internal IF.
        if isinstance(node, exp.If) and isinstance(node.parent, exp.Case) and node.arg_key == 'ifs':
            continue
        # MySQL logical XOR is also an exp.Func.
        if id(node) in window_functions or isinstance(node, exp.Xor):
            continue
        # PostgreSQL ^ parses as Pow without the source position of a POWER call.
        if isinstance(node, exp.Pow) and "start" not in node.meta:
            counts["arithmetic"] += 1
            continue
        for category, node_type in categories:
            if isinstance(node, node_type):
                counts[category] += 1
                break

    return FunctionCounts(window=len(window_functions), **counts)


@dataclass
class JoinCounts:
    natural: int = 0
    '''The number of NATURAL JOINs in the query.'''

    inner: int = 0
    '''The number of INNER JOINs in the query.'''
    outer: int = 0
    '''The number of OUTER JOINs in the query.'''
    self_joins: int = 0
    '''The number of different tables that are self-joined in the query.'''
    cross: int = 0
    '''The number of remaining Cartesian products.'''
    distinct_tables: int = 0


def _is_cartesian(join: exp.Join) -> bool:
    if join.kind == 'CROSS':
        return True
    if join.side or join.method or join.kind not in ('', 'INNER') or join.args.get('using'):
        return False
    on = join.args.get('on')
    return on is None or on.unnest() == exp.true()


def count_joins(
    select: exp.Expr,
    table_pairs: set[tuple[int, int]] | None = None,
    default_schema: str = '',
) -> JoinCounts:
    '''Classify joins in one SELECT and count each repeated table once, ignoring aliases.'''
    counts = JoinCounts()
    tables = Counter()
    for node in select.walk(prune=lambda n: n is not select and isinstance(n, exp.Select)):
        if isinstance(node, exp.Table) and isinstance(node.this, exp.Identifier):
            identity = table.identity(node, default_schema)
            tables[identity] += 1
        elif isinstance(node, exp.Join):
            if node.method == 'NATURAL':
                counts.natural += 1
            elif node.kind == 'OUTER' or (node.side in ('LEFT', 'RIGHT', 'FULL') and not node.kind):
                counts.outer += 1
            elif _is_cartesian(node):
                counts.cross += 1
            elif node.kind in ('', 'INNER'):
                counts.inner += 1

    if counts.cross and table_pairs:
        # Each connected group of sources contributes one side of a Cartesian product.
        # Multiple predicates between the same groups must not consume extra joins.
        groups = [{0}]
        for index, join in enumerate(select.args.get('joins', []), start=1):
            if _is_cartesian(join):
                groups.append({index})
            else:
                # A qualified join already contributes one non-Cartesian edge.
                left = next((min(a, b) for a, b in table_pairs if max(a, b) == index), index - 1)
                groups[left].add(index)
                groups.append(groups[left])

        for a, b in table_pairs:
            if max(a, b) >= len(groups):  # Correlated reference to an outer SELECT.
                continue
            left, right = groups[a], groups[b]
            if left is right:
                continue
            left.update(right)
            for index in right:
                groups[index] = left
            counts.cross -= 1
            counts.inner += 1

    counts.distinct_tables = len(tables)
    counts.self_joins = sum(amount >= 2 for amount in tables.values())
    return counts
