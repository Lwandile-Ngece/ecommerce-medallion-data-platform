"""
generate_data.py
-----------------
Synthetic data generator for the e-commerce OLTP portfolio project.

Two modes:
  --mode init         Full seed: categories, warehouses, products, inventory,
                       customers, and an initial batch of historical orders
                       spread over the past N months.
  --mode incremental   Simulates "one more day of business": a handful of new
                       orders, some order status progressions (pending ->
                       processing -> shipped -> delivered/returned), a few
                       product price changes, and a few customer address
                       updates. Run this repeatedly (e.g. once per "extract
                       cycle") to give your downstream batch/CDC extraction
                       something real to detect via updated_at.

Usage:
    python generate_data.py --mode init --scale medium
    python generate_data.py --mode incremental

Configure DB connection via environment variables (see .env.example):
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD
"""

import os
import random
import argparse
from datetime import datetime, timedelta

import psycopg2
from psycopg2.extras import execute_values
from faker import Faker
from dotenv import load_dotenv

load_dotenv()
fake = Faker()

# ------------------------------------------------------------------
# Scale presets: (num_customers, num_products, num_orders_init, months_history)
# ------------------------------------------------------------------
SCALE_PRESETS = {
    "small":  (2_000,  150, 20_000,  12),
    "medium": (20_000, 400, 150_000, 18),
    "large":  (100_000, 800, 600_000, 24),
}

CATEGORY_NAMES = [
    "Electronics", "Home & Kitchen", "Clothing", "Books", "Sports & Outdoors",
    "Beauty & Personal Care", "Toys & Games", "Grocery", "Office Supplies",
    "Pet Supplies",
]

WAREHOUSE_LOCATIONS = [
    ("Gauteng DC", "Johannesburg", "Gauteng", "South Africa"),
    ("Western Cape DC", "Cape Town", "Western Cape", "South Africa"),
    ("KZN DC", "Durban", "KwaZulu-Natal", "South Africa"),
    ("Eastern Cape DC", "Gqeberha", "Eastern Cape", "South Africa"),
    ("Free State DC", "Bloemfontein", "Free State", "South Africa"),
]

STATUS_FLOW = ["pending", "processing", "shipped", "delivered"]


def get_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "ecommerce"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
    )


# ------------------------------------------------------------------
# INIT MODE — one-time full seed
# ------------------------------------------------------------------

def seed_categories(conn):
    with conn.cursor() as cur:
        execute_values(
            cur,
            "INSERT INTO categories (category_name) VALUES %s ON CONFLICT DO NOTHING RETURNING category_id",
            [(name,) for name in CATEGORY_NAMES],
        )
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT category_id FROM categories")
        return [row[0] for row in cur.fetchall()]


def seed_warehouses(conn):
    with conn.cursor() as cur:
        execute_values(
            cur,
            "INSERT INTO warehouses (warehouse_name, city, region, country) VALUES %s",
            WAREHOUSE_LOCATIONS,
        )
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT warehouse_id FROM warehouses")
        return [row[0] for row in cur.fetchall()]


def seed_products(conn, category_ids, num_products):
    rows = []
    for i in range(num_products):
        cost = round(random.uniform(5, 500), 2)
        markup = random.uniform(1.2, 2.5)
        price = round(cost * markup, 2)
        rows.append((
            fake.unique.catch_phrase(),
            random.choice(category_ids),
            f"SKU-{i:06d}",
            price,
            cost,
        ))
    with conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO products (product_name, category_id, sku, price, cost)
               VALUES %s""",
            rows,
        )
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT product_id, price FROM products")
        return cur.fetchall()  # list of (product_id, price)


def seed_inventory(conn, product_rows, warehouse_ids):
    rows = []
    for product_id, _ in product_rows:
        for warehouse_id in warehouse_ids:
            rows.append((product_id, warehouse_id, random.randint(0, 500), 20))
    with conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO inventory (product_id, warehouse_id, stock_level, reorder_point)
               VALUES %s""",
            rows,
        )
    conn.commit()


def seed_customers(conn, num_customers, months_history):
    rows = []
    start_date = datetime.now() - timedelta(days=months_history * 30)
    for _ in range(num_customers):
        signup = fake.date_time_between(start_date=start_date, end_date="now")
        rows.append((
            fake.first_name(),
            fake.last_name(),
            fake.unique.email(),
            fake.phone_number()[:30],
            fake.street_address(),
            fake.city(),
            fake.province() if hasattr(fake, "province") else fake.state(),
            fake.postcode(),
            "South Africa",
            signup,
        ))
    with conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO customers
               (first_name, last_name, email, phone, address_line1, city,
                region, postal_code, country, signup_date)
               VALUES %s""",
            rows,
        )
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT customer_id, signup_date FROM customers")
        return cur.fetchall()


def resolve_final_status_and_dates(order_date):
    """Decide a realistic terminal status + shipped/delivered dates for a
    historical order, weighted so most orders complete successfully."""
    roll = random.random()
    if roll < 0.78:
        final_status = "delivered"
    elif roll < 0.90:
        final_status = "shipped"
    elif roll < 0.95:
        final_status = "returned"
    elif roll < 0.98:
        final_status = "cancelled"
    else:
        final_status = "processing"

    shipped_date = None
    delivered_date = None
    if final_status in ("shipped", "delivered", "returned"):
        shipped_date = order_date + timedelta(days=random.randint(1, 4))
    if final_status in ("delivered", "returned"):
        delivered_date = shipped_date + timedelta(days=random.randint(1, 6))

    return final_status, shipped_date, delivered_date


def generate_orders(conn, customers, product_rows, warehouse_ids, num_orders, months_history):
    """Bulk-generate historical orders + order_items with dates spread across
    the simulation window, weighted toward more recent activity."""
    start_date = datetime.now() - timedelta(days=months_history * 30)
    customer_ids_by_signup = customers  # list of (customer_id, signup_date)

    order_rows = []
    item_rows = []
    order_id_counter_query = "SELECT COALESCE(MAX(order_id), 0) FROM orders"
    with conn.cursor() as cur:
        cur.execute(order_id_counter_query)
        next_order_id = cur.fetchone()[0] + 1

    for i in range(num_orders):
        customer_id, signup_date = random.choice(customer_ids_by_signup)
        # order date must be after signup, weighted toward recent activity
        earliest = max(signup_date, start_date)
        span_days = max((datetime.now() - earliest).days, 1)
        skew = random.random() ** 1.5  # bias toward smaller (more recent) offsets
        order_date = earliest + timedelta(days=int(skew * span_days))
        warehouse_id = random.choice(warehouse_ids)
        status, shipped_date, delivered_date = resolve_final_status_and_dates(order_date)

        order_id = next_order_id + i
        order_rows.append((order_id, customer_id, warehouse_id, order_date,
                            status, shipped_date, delivered_date))

        num_items = random.randint(1, 5)
        chosen_products = random.sample(product_rows, k=min(num_items, len(product_rows)))
        for product_id, price in chosen_products:
            quantity = random.randint(1, 4)
            item_rows.append((order_id, product_id, quantity, price))

    with conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO orders
               (order_id, customer_id, warehouse_id, order_date, status,
                shipped_date, delivered_date)
               VALUES %s""",
            order_rows,
        )
        execute_values(
            cur,
            """INSERT INTO order_items (order_id, product_id, quantity, unit_price)
               VALUES %s""",
            item_rows,
        )
    conn.commit()
    print(f"Inserted {len(order_rows)} orders / {len(item_rows)} order_items")


def run_init(conn, scale):
    num_customers, num_products, num_orders, months_history = SCALE_PRESETS[scale]

    print("Seeding categories...")
    category_ids = seed_categories(conn)

    print("Seeding warehouses...")
    warehouse_ids = seed_warehouses(conn)

    print(f"Seeding {num_products} products...")
    product_rows = seed_products(conn, category_ids, num_products)

    print("Seeding inventory...")
    seed_inventory(conn, product_rows, warehouse_ids)

    print(f"Seeding {num_customers} customers over {months_history} months...")
    customers = seed_customers(conn, num_customers, months_history)

    print(f"Generating {num_orders} historical orders...")
    generate_orders(conn, customers, product_rows, warehouse_ids, num_orders, months_history)

    print("Init complete.")


# ------------------------------------------------------------------
# INCREMENTAL MODE — simulate "one more day" of business activity
# ------------------------------------------------------------------

def incremental_new_orders(conn, num_new_orders=200):
    with conn.cursor() as cur:
        cur.execute("SELECT customer_id, signup_date FROM customers ORDER BY random() LIMIT 5000")
        customers = cur.fetchall()
        cur.execute("SELECT product_id, price FROM products WHERE is_active = TRUE")
        product_rows = cur.fetchall()
        cur.execute("SELECT warehouse_id FROM warehouses")
        warehouse_ids = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT COALESCE(MAX(order_id), 0) FROM orders")
        next_order_id = cur.fetchone()[0] + 1

    now = datetime.now()
    order_rows = []
    item_rows = []
    for i in range(num_new_orders):
        customer_id, _ = random.choice(customers)
        warehouse_id = random.choice(warehouse_ids)
        order_id = next_order_id + i
        order_rows.append((order_id, customer_id, warehouse_id, now, "pending", None, None))
        for product_id, price in random.sample(product_rows, k=random.randint(1, 5)):
            item_rows.append((order_id, product_id, random.randint(1, 4), price))

    with conn.cursor() as cur:
        execute_values(cur, """INSERT INTO orders
            (order_id, customer_id, warehouse_id, order_date, status, shipped_date, delivered_date)
            VALUES %s""", order_rows)
        execute_values(cur, """INSERT INTO order_items
            (order_id, product_id, quantity, unit_price) VALUES %s""", item_rows)
    conn.commit()
    print(f"Created {len(order_rows)} new orders (status=pending)")


def incremental_progress_statuses(conn, batch_size=500):
    """Move a batch of in-flight orders to the next stage in STATUS_FLOW."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT order_id, status FROM orders
            WHERE status IN ('pending', 'processing', 'shipped')
            ORDER BY random() LIMIT %s
        """, (batch_size,))
        in_flight = cur.fetchall()

    updates_by_status = {}
    for order_id, status in in_flight:
        if status not in STATUS_FLOW:
            continue
        idx = STATUS_FLOW.index(status)
        if idx + 1 < len(STATUS_FLOW):
            next_status = STATUS_FLOW[idx + 1]
        else:
            continue
        updates_by_status.setdefault(next_status, []).append(order_id)

    with conn.cursor() as cur:
        for next_status, ids in updates_by_status.items():
            extra_col = ""
            params = [next_status]
            if next_status == "shipped":
                extra_col = ", shipped_date = now()"
            elif next_status == "delivered":
                extra_col = ", delivered_date = now()"
            cur.execute(
                f"UPDATE orders SET status = %s{extra_col} WHERE order_id = ANY(%s)",
                (next_status, ids),
            )
    conn.commit()
    print(f"Progressed {len(in_flight)} orders to their next status")


def incremental_price_changes(conn, num_changes=15):
    with conn.cursor() as cur:
        cur.execute("SELECT product_id, price FROM products ORDER BY random() LIMIT %s", (num_changes,))
        products = cur.fetchall()
        for product_id, price in products:
            new_price = round(float(price) * random.uniform(0.9, 1.15), 2)
            cur.execute("UPDATE products SET price = %s WHERE product_id = %s", (new_price, product_id))
    conn.commit()
    print(f"Updated prices for {num_changes} products")


def incremental_address_changes(conn, num_changes=10):
    with conn.cursor() as cur:
        cur.execute("SELECT customer_id FROM customers ORDER BY random() LIMIT %s", (num_changes,))
        customer_ids = [r[0] for r in cur.fetchall()]
        for customer_id in customer_ids:
            cur.execute(
                "UPDATE customers SET address_line1 = %s, city = %s, postal_code = %s WHERE customer_id = %s",
                (fake.street_address(), fake.city(), fake.postcode(), customer_id),
            )
    conn.commit()
    print(f"Updated addresses for {num_changes} customers")


def run_incremental(conn):
    incremental_new_orders(conn)
    incremental_progress_statuses(conn)
    incremental_price_changes(conn)
    incremental_address_changes(conn)
    print("Incremental cycle complete.")


# ------------------------------------------------------------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E-commerce OLTP data generator")
    parser.add_argument("--mode", choices=["init", "incremental"], required=True)
    parser.add_argument("--scale", choices=list(SCALE_PRESETS.keys()), default="medium",
                         help="Only used with --mode init")
    args = parser.parse_args()

    connection = get_connection()
    try:
        if args.mode == "init":
            run_init(connection, args.scale)
        else:
            run_incremental(connection)
    finally:
        connection.close()
