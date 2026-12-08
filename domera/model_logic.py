import ast
import operator

import sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import Scope, traverse_scope
from pyspark.sql import Column, DataFrame, GroupedData, functions as F


class ModelError(ValueError):
    pass


def read_only_query(code):
    try:
        expressions = sqlglot.parse(code, read="spark")
    except sqlglot.errors.SqlglotError as exc:
        raise ModelError(str(exc)) from exc

    if len(expressions) != 1 or not isinstance(expressions[0], exp.Query):
        raise ModelError("Use one SELECT query. CTEs and set operations are supported.")
    query = expressions[0]
    for node in query.walk():
        if isinstance(node, (exp.DDL, exp.DML, exp.Command, exp.Into, exp.QueryTransform)):
            raise ModelError("Use a read-only SELECT query.")
        if isinstance(node, exp.Func) and node.sql_name() in {"JAVA_METHOD", "REFLECT", "REFLECT2"}:
            raise ModelError("Java reflection is unavailable in SQL queries.")
        if isinstance(node, exp.Anonymous) and node.name.lower() not in {
            "approx_count_distinct", "collect_list", "collect_set", "date_format", "explode",
            "explode_outer", "from_json", "get_json_object", "monotonically_increasing_id",
            "named_struct", "posexplode", "size", "to_json", "unix_timestamp",
        }:
            raise ModelError(f"SQL function {node.name} is unavailable.")
    return query


def sql_query(code, inputs):
    query = read_only_query(code)
    for node in query.find_all(exp.Table):
        if node.db or node.catalog or not isinstance(node.this, exp.Identifier):
            raise ModelError("Refer to Delta tables by their input aliases.")
    used = set()
    for scope in traverse_scope(query):
        for _, relation in scope.selected_sources.values():
            if isinstance(relation, Scope):
                continue
            if not isinstance(relation, exp.Table) or relation.name not in inputs:
                raise ModelError(f"Unknown input {relation.name!r}. Bind a Delta table to that alias.")
            used.add(relation.name)
    if used != set(inputs):
        raise ModelError("Use each bound input alias in the query, or remove unused inputs.")
    return query.sql(dialect="spark")


def warehouse_query(code, schemas):
    query = read_only_query(code)
    tables = set()
    for scope in traverse_scope(query):
        for _, relation in scope.selected_sources.values():
            if isinstance(relation, Scope):
                continue
            if (not isinstance(relation, exp.Table)
                    or not isinstance(relation.this, exp.Identifier)
                    or relation.catalog or relation.db not in schemas):
                raise ModelError("Use a qualified table name such as bronze.ecommerce_events.")
            tables.add((relation.db, relation.name))
    return query.sql(dialect="spark"), sorted(tables)


FRAME_METHODS = {
    "select", "filter", "where", "withColumn", "withColumnRenamed", "drop", "distinct",
    "dropDuplicates", "groupBy", "agg", "join", "union", "unionByName", "orderBy", "sort",
    "limit", "alias", "fillna", "dropna",
}
COLUMN_METHODS = {"alias", "asc", "desc", "cast", "isNull", "isNotNull", "isin", "between", "otherwise"}
GROUP_METHODS = {"agg", "count", "sum", "avg", "mean", "max", "min"}
FUNCTIONS = {
    "col", "lit", "count", "countDistinct", "sum", "avg", "min", "max", "round", "coalesce",
    "when", "lower", "upper", "concat", "concat_ws", "trim", "length", "to_date", "year",
    "month", "date_trunc", "current_date", "current_timestamp", "abs", "desc", "asc",
}
BINARY = {
    ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
    ast.Div: operator.truediv, ast.Mod: operator.mod, ast.BitAnd: operator.and_,
    ast.BitOr: operator.or_, ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.Lt: operator.lt,
    ast.LtE: operator.le, ast.Gt: operator.gt, ast.GtE: operator.ge,
}
UNARY = {ast.Invert: operator.invert, ast.USub: operator.neg}


class DataFrameLogic:
    def __init__(self, code, inputs):
        try:
            self.program = ast.parse(code)
        except SyntaxError as exc:
            raise ModelError(f"Python syntax error on line {exc.lineno}: {exc.msg}") from exc
        self.inputs = set(inputs)
        self.names = set(inputs)
        self.used = set()
        for statement in self.program.body:
            if (
                not isinstance(statement, ast.Assign) or len(statement.targets) != 1
                or not isinstance(statement.targets[0], ast.Name)
            ):
                raise ModelError("Write DataFrame assignments, ending with an assignment to result.")
            name = statement.targets[0].id
            if name in self.inputs or name == "F" or name.startswith("_"):
                raise ModelError(f"Cannot assign to {name}.")
            self._validate(statement.value)
            self.names.add(name)
        if not self.program.body or self.program.body[-1].targets[0].id != "result":
            raise ModelError("The last assignment must be to result.")
        if self.used != self.inputs:
            raise ModelError("Use each bound input alias in the program, or remove unused inputs.")

    def _validate(self, node):
        if isinstance(node, ast.Name) and node.id in self.names:
            if node.id in self.inputs:
                self.used.add(node.id)
            return
        if isinstance(node, ast.Constant) and isinstance(node.value, (str, bool, int, float, type(None))):
            return
        if isinstance(node, (ast.List, ast.Tuple)):
            for child in node.elts:
                self._validate(child)
            return
        if isinstance(node, ast.Subscript):
            self._validate(node.value)
            self._validate(node.slice)
            return
        if isinstance(node, ast.BinOp) and type(node.op) in BINARY:
            self._validate(node.left)
            self._validate(node.right)
            return
        if isinstance(node, ast.Compare) and len(node.ops) == 1 and type(node.ops[0]) in BINARY:
            self._validate(node.left)
            self._validate(node.comparators[0])
            return
        if isinstance(node, ast.UnaryOp) and type(node.op) in UNARY:
            self._validate(node.operand)
            return
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            receiver, method = node.func.value, node.func.attr
            if isinstance(receiver, ast.Name) and receiver.id == "F":
                if method not in FUNCTIONS:
                    raise ModelError(f"Spark function F.{method} is unavailable.")
            elif method in FRAME_METHODS | COLUMN_METHODS | GROUP_METHODS:
                self._validate(receiver)
            else:
                raise ModelError(f"DataFrame method {method} is unavailable.")
            for arg in node.args:
                self._validate(arg)
            for keyword in node.keywords:
                if keyword.arg is None:
                    raise ModelError("Pass named arguments explicitly.")
                self._validate(keyword.value)
            return
        raise ModelError(f"Unsupported Python expression on line {node.lineno}.")

    def run(self, frames):
        values = dict(frames)
        for statement in self.program.body:
            values[statement.targets[0].id] = self._evaluate(statement.value, values)
        if not isinstance(values["result"], DataFrame):
            raise ModelError("result must be a PySpark DataFrame.")
        return values["result"]

    def _evaluate(self, node, values):
        if isinstance(node, ast.Name):
            return values[node.id]
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, (ast.List, ast.Tuple)):
            return [self._evaluate(child, values) for child in node.elts]
        if isinstance(node, ast.Subscript):
            frame = self._evaluate(node.value, values)
            key = self._evaluate(node.slice, values)
            if not isinstance(frame, DataFrame) or not isinstance(key, str):
                raise ModelError("Use brackets to select a DataFrame column by name.")
            return frame[key]
        if isinstance(node, ast.UnaryOp):
            return UNARY[type(node.op)](self._evaluate(node.operand, values))
        if isinstance(node, (ast.BinOp, ast.Compare)):
            op, right = (node.op, node.right) if isinstance(node, ast.BinOp) else (node.ops[0], node.comparators[0])
            return BINARY[type(op)](self._evaluate(node.left, values), self._evaluate(right, values))
        receiver, method = node.func.value, node.func.attr
        args = [self._evaluate(arg, values) for arg in node.args]
        kwargs = {kw.arg: self._evaluate(kw.value, values) for kw in node.keywords}
        if isinstance(receiver, ast.Name) and receiver.id == "F":
            return getattr(F, method)(*args, **kwargs)
        obj = self._evaluate(receiver, values)
        for kind, methods in ((DataFrame, FRAME_METHODS), (Column, COLUMN_METHODS), (GroupedData, GROUP_METHODS)):
            if isinstance(obj, kind) and method in methods:
                if method in {"filter", "where"} and not isinstance(
                    args[0] if args else kwargs.get("condition"), Column
                ):
                    raise ModelError("Pass a Spark Column expression to filter or where.")
                return getattr(obj, method)(*args, **kwargs)
        raise ModelError(f"{method} is unavailable on {type(obj).__name__}.")
