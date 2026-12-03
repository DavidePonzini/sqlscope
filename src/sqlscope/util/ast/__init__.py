'''Utility functions for processing SQL ASTs made with sqlglot.'''

from dataclasses import dataclass

from . import column, function, subquery, table

import sqlglot.optimizer.normalize
from sqlglot import exp
from copy import deepcopy

def extract_DNF(expr) -> list[exp.Expression]:
    '''Given a boolean expression, extract its Disjunctive Normal Form (DNF)'''
    expr = deepcopy(expr)       # Avoid modifying the original expression

    # Remove outer parentheses
    while isinstance(expr, exp.Paren):
        expr = expr.this

    dnf_expr = sqlglot.optimizer.normalize.normalize(expr, dnf=True)

    if not isinstance(dnf_expr, exp.Or):
        return [dnf_expr]
    
    disjuncts = dnf_expr.flatten()  # list Di (A1 OR A2 OR ... OR Dn)
    
    result: list[exp.Expression] = []
    for disj in disjuncts:
        # Remove outer parentheses from each disjunct
        while isinstance(disj, exp.Paren):
            disj = disj.this
        result.append(disj)

    return result

def extract_CNF(expr) -> list[exp.Expression]:
    '''Given a boolean expression, extract its Conjunctive Normal Form (CNF)'''
    expr = deepcopy(expr)       # Avoid modifying the original expression

    # Remove outer parentheses
    while isinstance(expr, exp.Paren):
        expr = expr.this

    cnf_expr = sqlglot.optimizer.normalize.normalize(expr, dnf=False)

    if not isinstance(cnf_expr, exp.And):
        return [cnf_expr]
    
    conjuncts = cnf_expr.flatten()  # list Ci (A1 AND A2 AND ... AND Cn)

    result: list[exp.Expression] = []
    for conj in conjuncts:
        # Remove outer parentheses from each conjunct
        while isinstance(conj, exp.Paren):
            conj = conj.this
        result.append(conj)

    return result

def extract_column_equalities(expr: exp.Expression) -> list[tuple[exp.Column, exp.Column]]:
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
    binary: int = 0
    '''Other binary operators (arithmetic, concatenation, bitwise operators, XOR).'''
    unary: int = 0
    '''Unary operators (NOT, -, ~)'''
    window: int = 0
    '''Window functions (OVER (...) wrapper)'''
    cast: int = 0
    '''CAST(x AS y) and x::y'''
    other: int = 0
    '''Other function calls not covered above (e.g., COALESCE, NULLIF, EXTRACT, etc.)'''

    @property
    def operators(self) -> int:
        return self.predicate + self.binary + self.unary

    @property
    def total(self) -> int:
        return (
            self.aggregation +
            self.connector +
            self.operators +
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
        ('aggregation', exp.AggFunc),
        ('cast', exp.Cast),
        ('binary', exp.Binary),
        ('unary', exp.Unary),
        ('other', exp.Func),
    )
    counts = dict.fromkeys((category for category, _ in categories), 0)
    for node in expr.walk():
        if id(node) in window_functions:
            continue
        for category, node_type in categories:
            if isinstance(node, node_type):
                counts[category] += 1
                break

    return FunctionCounts(window=len(window_functions), **counts)
