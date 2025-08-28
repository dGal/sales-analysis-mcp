import os
import asyncpg
from mcp.server.fastmcp import FastMCP
from typing import List
from dotenv import load_dotenv

load_dotenv()

# Shared MCP server
mcp = FastMCP("sales-analysis-mcp")


async def fetch_data(*args, **kwargs):
    pool = await asyncpg.create_pool(
        user=os.getenv('POSTGRES_USER'),
        password=os.getenv('POSTGRES_PASSWORD'),
        database=os.getenv('POSTGRES_DB'),
        host=os.getenv('POSTGRES_HOST'),
        port=5432
    )

    async with pool.acquire() as conn:
        rows = await get_profit_change_by_segment(conn, *args, **kwargs)

    await pool.close()
    return [dict(row) for row in rows]


async def get_profit_change_by_segment(
    conn: asyncpg.Connection,
    time_values: List[str],
    group_by: List[str] = ["bu", "product", "company"],
    where_sql: str = "",
    limit: int = 10
):
    """
    Fetch profit change between two months/years by BU, product, company.

    Args:
        conn: asyncpg.Connection
        time_values: list of exactly two time periods (e.g. ['2022/04', '2022/05'] or ['2022', '2023'])
        group_by: columns to group by
        where_sql: optional WHERE clause
        limit: number of rows
    """
    assert len(time_values) == 2, "Exactly two time values required"
    t1, t2 = time_values

    group_by_clause = ", ".join(group_by)
    select_clause = ",\n            ".join(group_by)

    if where_sql:
        where_sql = "WHERE " + where_sql

    profit_expr = """
        COALESCE(quantity,0) * (COALESCE(selling_price,0) - COALESCE(product_cost,0))
    """

    sql = f"""
    WITH params AS (
        SELECT $1::text AS t1, $2::text AS t2
    ),
    calc AS (
        SELECT
            {select_clause},

            SUM(
                CASE WHEN (sd.month = params.t1 OR sd.month LIKE params.t1 || '%')
                THEN {profit_expr} ELSE 0 END
            ) AS profit_t1_jpy,

            SUM(
                CASE WHEN (sd.month = params.t2 OR sd.month LIKE params.t2 || '%')
                THEN {profit_expr} ELSE 0 END
            ) AS profit_t2_jpy

        FROM sales_data_v2 sd, params
        {where_sql}
        GROUP BY {group_by_clause}
    ),
    final AS (
        SELECT *,
            profit_t2_jpy - profit_t1_jpy AS profit_change,
            SUM(profit_t2_jpy - profit_t1_jpy) OVER () AS total_profit_change
        FROM calc
    )
    SELECT
        {select_clause},
        profit_t1_jpy,
        profit_t2_jpy,
        profit_change,
        CASE
            WHEN total_profit_change = 0 THEN 0
            ELSE ROUND((profit_change::numeric / ABS(total_profit_change)) * 100, 2)
        END AS percent_profit_change
    FROM final
    ORDER BY ABS(profit_change) DESC
    LIMIT {limit};
    """

    return await conn.fetch(sql, t1, t2)


@mcp.tool()
async def get_profit_change(
    time_values: List[str],
    group_by: List[str] = ["bu", "product", "company"],
    where_sql: str = "",
    limit: int = 10
) -> dict:
    """
    Get profit change data for two time periods using new v2 sales_data.

    Args:
        time_values: list of two values (e.g. ['2022/02', '2022/03'], or ['2022', '2023'])
        group_by: list of columns to group by
        where_sql: optional WHERE clause
        limit: number of rows

    Returns:
        List of records with profit change and contribution percentages
    """
    rows = await fetch_data(time_values, group_by, where_sql, limit)
    return rows


if __name__ == "__main__":
    import asyncio
    from pprint import pprint

    rows = asyncio.run(
        fetch_data(
            ["2022/04", "2022/05"],
            ["bu", "product", "company"],
            where_sql="company = 'DDA'",
            limit=5
        )
    )
    pprint(rows)
