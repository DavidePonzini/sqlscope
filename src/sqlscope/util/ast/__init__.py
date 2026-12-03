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
    '''Logical operators (AND, OR, XOR)'''
    predicate: int = 0
    '''Comparison operators (=, !=, >, <, IN, LIKE, IS, BETWEEN)'''
    binary: int = 0
    '''Arithmetic operators (+, -, *, /, ||, bitwise operators)'''
    unary: int = 0
    '''Unary operators (NOT, -, ~)'''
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
            self.binary +
            self.unary +
            self.window +
            self.cast +
            self.other
        )

def count_functions(expr: exp.Expr) -> FunctionCounts:
    TYPES = (
        exp.Func,      # Any function call, including the ones below
        exp.AggFunc,   # COUNT, SUM, AVG, etc.
        exp.Connector, # AND, OR, XOR
        exp.Predicate, # =, !=, >, <, IN, LIKE, IS, BETWEEN
        exp.Binary,    # +, -, *, /, ||, bitwise operators
        exp.Unary,     # NOT, -, ~
        exp.Window,    # OVER (...) wrapper
        exp.Cast,      # CAST(x AS y) and x::y
    )

    counts: dict[type, int] = {}
    for t in TYPES:
        counts[t] = len(list(expr.find_all(t)))

    return FunctionCounts(
        aggregation=counts[exp.AggFunc],
        connector=counts[exp.Connector],
        predicate=counts[exp.Predicate],
        binary=counts[exp.Binary],
        unary=counts[exp.Unary],
        window=counts[exp.Window],
        cast=counts[exp.Cast],
        other=counts[exp.Func] - sum(counts[t] for t in TYPES if t != exp.Func),
    )    