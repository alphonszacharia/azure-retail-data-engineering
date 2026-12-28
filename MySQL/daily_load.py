"""Create one synthetic retail batch per India calendar day.

Setup (run once):
  python -m pip install mysql-connector-python keyring
  python -m keyring set RetailMySQL retail_user

As a MySQL administrator, create this table in retail_db first:
  CREATE TABLE IF NOT EXISTS retail_db.daily_load_log (
      load_date DATE NOT NULL PRIMARY KEY,
      completed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
  ) ENGINE=InnoDB;

Run: python daily_load.py
The log row and all data changes commit together. A successful day's batch
cannot be repeated, and an unsuccessful batch can be retried safely.
"""

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import logging
import random

import keyring
import mysql.connector
from mysql.connector import errorcode


IST = timezone(timedelta(hours=5, minutes=30))
KEYRING_SERVICE = "RetailMySQL"

# Adjust these to change the volume of the daily batch.
NEW_CUSTOMERS = 10
CUSTOMER_UPDATES = 5
NEW_PRODUCTS = 2
PRODUCT_UPDATES = 5
STORE_UPDATES = 1
NEW_SALES = 200

LOCATIONS = [
    ("Kochi", "Kerala"), ("Thiruvananthapuram", "Kerala"),
    ("Kozhikode", "Kerala"), ("Thrissur", "Kerala"),
    ("Bengaluru", "Karnataka"), ("Mysuru", "Karnataka"),
    ("Chennai", "Tamil Nadu"), ("Coimbatore", "Tamil Nadu"),
    ("Mumbai", "Maharashtra"), ("Pune", "Maharashtra"),
    ("Hyderabad", "Telangana"), ("Ahmedabad", "Gujarat"),
    ("New Delhi", "Delhi"), ("Kolkata", "West Bengal"),
]
FIRST_NAMES = ["Asha", "Anu", "Dev", "Isha", "Kiran", "Maya", "Neha",
               "Nikhil", "Priya", "Rahul", "Riya", "Sara", "Vijay", "Zoya"]
LAST_NAMES = ["Menon", "Nair", "Patel", "Rao", "Shah", "Singh", "Thomas",
              "Joseph", "Das", "Kumar", "Verma", "Gupta"]


def different_location(old_city, old_state):
    return random.choice([loc for loc in LOCATIONS
                          if loc != (old_city, old_state)])


def sample_rows(rows, count, label):
    """Select distinct rows; fail rather than silently underfill a batch."""
    if len(rows) < count:
        raise ValueError(f"Need at least {count} eligible {label}; found {len(rows)}")
    return random.sample(rows, count)


def generate_batch(cursor, now):
    # Update existing customers (Silver SCD Type 2).
    cursor.execute("SELECT customer_id, city, state FROM customers")
    customers = cursor.fetchall()
    for customer_id, city, state in sample_rows(customers, CUSTOMER_UPDATES, "customers"):
        new_city, new_state = different_location(city, state)
        cursor.execute(
            "UPDATE customers SET city = %s, state = %s WHERE customer_id = %s",
            (new_city, new_state, customer_id),
        )

    # Update existing product prices (Silver SCD Type 1).
    cursor.execute("SELECT product_id, price FROM products WHERE price > 0")
    products = cursor.fetchall()
    for product_id, price in sample_rows(products, PRODUCT_UPDATES, "products"):
        # Ensure the new price is positive, different, and fits DECIMAL(10,2).
        delta = Decimal(random.choice([5, 10, 20, 50]))
        new_price = price + delta
        if new_price > Decimal("99999999.99"):
            new_price = price - delta
        cursor.execute("UPDATE products SET price = %s WHERE product_id = %s",
                       (new_price, product_id))

    # Update existing stores (Silver SCD Type 1).
    cursor.execute("SELECT store_id, city, state FROM stores")
    stores = cursor.fetchall()
    for store_id, city, state in sample_rows(stores, STORE_UPDATES, "stores"):
        new_city, new_state = different_location(city, state)
        cursor.execute("UPDATE stores SET city = %s, state = %s WHERE store_id = %s",
                       (new_city, new_state, store_id))

    # New customers; MySQL creates IDs and timestamps automatically.
    new_customers = []
    for _ in range(NEW_CUSTOMERS):
        city, state = random.choice(LOCATIONS)
        name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
        new_customers.append((name, city, state))
    cursor.executemany(
        "INSERT INTO customers (customer_name, city, state) VALUES (%s, %s, %s)",
        new_customers,
    )

    # Reuse existing categories to avoid introducing inconsistent categories.
    cursor.execute("SELECT DISTINCT category FROM products WHERE category IS NOT NULL AND category <> ''")
    categories = [row[0] for row in cursor.fetchall()] or ["General"]
    new_products = []
    for index in range(1, NEW_PRODUCTS + 1):
        category = random.choice(categories)
        name = f"{category[:65]} Item {now:%Y%m%d}-{index}"
        price = Decimal(random.randint(100, 10000)) + Decimal("0.99")
        new_products.append((name, category, price))
    cursor.executemany(
        "INSERT INTO products (product_name, category, price) VALUES (%s, %s, %s)",
        new_products,
    )

    # Fetch real keys and current product prices, including today's new rows.
    cursor.execute("SELECT customer_id FROM customers")
    customer_ids = [row[0] for row in cursor.fetchall()]
    cursor.execute("SELECT product_id, price FROM products WHERE price > 0")
    available_products = cursor.fetchall()
    cursor.execute("SELECT store_id FROM stores")
    store_ids = [row[0] for row in cursor.fetchall()]
    if not (customer_ids and available_products and store_ids):
        raise ValueError("Customers, positive-price products and stores are required")

    # sale_date is a local-business datetime, between midnight and now in IST.
    local_now = now.replace(tzinfo=None)
    midnight = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    elapsed = int((local_now - midnight).total_seconds())
    sales = []
    for _ in range(NEW_SALES):
        product_id, price = random.choice(available_products)
        sales.append((
            random.choice(customer_ids), product_id, random.choice(store_ids),
            random.randint(1, 5), price,
            midnight + timedelta(seconds=random.randint(0, elapsed)),
        ))
    cursor.executemany(
        """INSERT INTO sales (customer_id, product_id, store_id, quantity,
                              unit_price, sale_date)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        sales,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=3306, type=int)
    parser.add_argument("--user", default="retail_user")
    parser.add_argument("--database", default="retail_db")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    connection = None
    cursor = None
    try:
        password = keyring.get_password(KEYRING_SERVICE, args.user)
        if not password:
            raise RuntimeError(f"Password missing. Run: python -m keyring set {KEYRING_SERVICE} {args.user}")
        connection = mysql.connector.connect(
            host=args.host, port=args.port, user=args.user, password=password,
            database=args.database, autocommit=False, connection_timeout=15,
        )
        cursor = connection.cursor()
        now = datetime.now(IST)
        load_date = now.date()

        # The primary key also prevents concurrent runs for the same date.
        connection.start_transaction()
        try:
            cursor.execute("INSERT INTO daily_load_log (load_date) VALUES (%s)", (load_date,))
        except mysql.connector.IntegrityError as exc:
            if exc.errno != errorcode.ER_DUP_ENTRY:
                raise
            connection.rollback()
            logging.info("Batch for %s was already successful. No changes made.", load_date)
            return 0

        generate_batch(cursor, now)
        cursor.execute("UPDATE daily_load_log SET completed_at = CURRENT_TIMESTAMP WHERE load_date = %s",
                       (load_date,))
        connection.commit()
        logging.info("Completed %s: customers +%s/~%s; products +%s/~%s; stores ~%s; sales +%s",
                     load_date, NEW_CUSTOMERS, CUSTOMER_UPDATES, NEW_PRODUCTS,
                     PRODUCT_UPDATES, STORE_UPDATES, NEW_SALES)
        return 0
    except Exception:
        if connection is not None:
            connection.rollback()
        logging.exception("Daily batch failed; uncommitted changes rolled back.")
        return 1
    finally:
        if cursor is not None:
            cursor.close()
        if connection is not None:
            connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
