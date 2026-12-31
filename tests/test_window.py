import pytest

from sqltree import parser as p
from sqltree.api import sqltree
from sqltree.dialect import Dialect, Vendor
from sqltree.formatter import format
from sqltree.visitor import walk


def test_window_expression() -> None:
    query = "select sum(x) over (partition by a,b order by c desc,d) + 1 as n from t"
    tree = sqltree(query)
    assert isinstance(tree, p.Select)
    expr = tree.select_exprs[0].node.expr
    assert isinstance(expr, p.BinOp)
    assert isinstance(expr.left, p.WindowFunction)
    assert isinstance(expr.left.window, p.WindowSpec)
    assert [
        node.text for node in walk(expr.left.window) if isinstance(node, p.Identifier)
    ] == ["a", "b", "c", "d"]
    assert format(query) == (
        "SELECT sum(x) OVER (PARTITION BY a, b ORDER BY c DESC, d) + 1 AS n\nFROM t\n"
    )


def test_named_window() -> None:
    query = (
        "select row_number() over w, lag(x, 1) over (w order by y) from t "
        "window w as (partition by a), w2 as (order by b) order by z"
    )
    assert format(query) == (
        "SELECT ROW_NUMBER() OVER w, LAG(x, 1) OVER (w ORDER BY y)\n"
        "FROM t\nWINDOW w AS (PARTITION BY a), w2 AS (ORDER BY b)\nORDER BY z\n"
    )


@pytest.mark.parametrize("window", ["(`rows` ORDER BY y)", "`rows`"])
def test_quoted_window_name(window: str) -> None:
    query = f"SELECT sum(x) OVER {window}\nFROM t\nWINDOW `rows` AS (PARTITION BY z)"
    assert format(query) == query + "\n"
    assert format(format(query)) == format(query)


@pytest.mark.parametrize(
    "spec",
    [
        "",
        "ORDER BY x",
        "PARTITION BY a ORDER BY b",
        "ORDER BY x ROWS 3 PRECEDING",
        "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
        "ORDER BY x RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN %s PRECEDING AND 1 FOLLOWING",
    ],
)
def test_window_spec(spec: str) -> None:
    query = f"SELECT sum(x) OVER ({spec}) FROM t"
    assert format(query.lower()) == query.replace(" FROM t", "\nFROM t\n")
    assert format(format(query)) == format(query)


@pytest.mark.parametrize(
    "expr",
    [
        "sum(x) over",
        "sum(x) over (partition by)",
        "sum(x) over (order by x partition by y)",
        "sum(x) over (rows between 1 preceding)",
        "sum(x) over (rows current)",
        "x over ()",
    ],
)
def test_invalid_window(expr: str) -> None:
    with pytest.raises(p.ParseError):
        sqltree(f"SELECT {expr}")


def test_old_mysql() -> None:
    with pytest.raises(p.ParseError):
        sqltree("SELECT sum(x) OVER ()", Dialect(Vendor.mysql, (5, 7)))
