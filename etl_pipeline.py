import psycopg2
import psycopg2.extras
from datetime import date


def run_etl():

    conn = psycopg2.connect(
    host="host.docker.internal",
    port=5433,
    dbname="postgres",
    user="postgres",
    password="postgres"
    )

    cursor = conn.cursor(
        cursor_factory=psycopg2.extras.DictCursor
    )

    # =====================================================
    # WATERMARK
    # =====================================================

    cursor.execute("""
        SELECT MAX(order_date)
        FROM analytics_db.sales_summary
    """)

    result = cursor.fetchone()[0]

    watermark = result if result else date(2000, 1, 1)

    print(f"\nWatermark: {watermark}")
    print(f"Loading orders after {watermark}\n")

    # =====================================================
    # EXTRACT
    # =====================================================

    cursor.execute("""
        SELECT *
        FROM orders_db.orders
        WHERE status = %s
        AND order_date > %s
    """, ("completed", watermark))

    orders = cursor.fetchall()

    print(f"Extracted {len(orders)} new orders from source\n")

    # =====================================================
    # EXTRACT PRODUCTS
    # =====================================================

    cursor.execute("""
        SELECT *
        FROM products_db.products
    """)

    products = {
        row["product_id"]: row
        for row in cursor.fetchall()
    }

    print(f"Products Extracted: {len(products)}")

    # =====================================================
    # TRANSFORM
    # =====================================================

    transformed = []
    skipped_rows = 0

    for order in orders:

        product = products.get(order["product_id"])

        if not product:
            skipped_rows += 1
            continue

        total_amount = (
            order["quantity"] *
            product["unit_price"]
        )

        order_month = (
            order["order_date"]
            .strftime("%Y-%m")
        )

        transformed.append((
            order["order_id"],
            order["customer_name"],
            product["product_name"],
            product["category"],
            order["quantity"],
            product["unit_price"],
            total_amount,
            order["order_date"],
            order_month,
            order["status"]
        ))

    # =====================================================
    # TRANSFORMED RECORDS
    # =====================================================

    if transformed:

        print("\nTransformed Records:\n")

        for row in transformed:
            print(row)

    # =====================================================
    # LOAD
    # =====================================================

    insert_query = """
    INSERT INTO analytics_db.sales_summary (
        order_id,
        customer_name,
        product_name,
        category,
        quantity,
        unit_price,
        total_amount,
        order_date,
        order_month,
        status
    )
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON CONFLICT (order_id)
    DO NOTHING
    """

    if transformed:

        cursor.executemany(
            insert_query,
            transformed
        )

        conn.commit()

    # =====================================================
    # SUMMARY
    # =====================================================

    print("\n===== ETL SUMMARY =====")
    print(f"Watermark          : {watermark}")
    print(f"Orders Extracted   : {len(orders)}")
    print(f"Products Extracted : {len(products)}")
    print(f"Rows Skipped       : {skipped_rows}")
    print(f"Rows Loaded        : {len(transformed)}")
    print("=======================\n")

    cursor.close()
    conn.close()


if __name__ == "__main__":
    run_etl()