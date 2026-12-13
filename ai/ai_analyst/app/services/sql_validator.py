
import sqlglot
from sqlglot import exp


class SQLValidationError(ValueError):
    pass


def validate_sql(
    sql: str,
    database: str,
    table_name: str,
) -> str:
    """
    Allow a single SELECT statement referencing only
    the approved World Bank table.
    """

    try:
        statements = sqlglot.parse(sql, read="clickhouse")
    except sqlglot.errors.ParseError as exc:
        raise SQLValidationError(
            f"Invalid ClickHouse SQL: {exc}"
        ) from exc

    if len(statements) != 1 or statements[0] is None:
        raise SQLValidationError(
            "Exactly one SQL statement is allowed."
        )

    statement = statements[0]

    if not isinstance(statement, exp.Select):
        raise SQLValidationError(
            "Only SELECT queries are allowed."
        )

    if statement.args.get("with") is not None:
        raise SQLValidationError(
            "CTEs are not allowed in this initial version."
        )

    tables = list(statement.find_all(exp.Table))

    if not tables:
        raise SQLValidationError(
            "Query must reference the approved table."
        )

    for referenced_table in tables:
        if (
            referenced_table.name.lower() != table_name.lower()
            or referenced_table.db.lower() != database.lower()
        ):
            raise SQLValidationError(
                "Query references an unauthorized table."
            )

    return statement.sql(dialect="clickhouse")
