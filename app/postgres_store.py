"""Хранилище TechShop с отдельными подключениями для записи и чтения."""

from contextlib import contextmanager
from os import environ

import psycopg
from psycopg.rows import dict_row


class DatabaseUnavailable(Exception):
    """Запрос к настроенному узлу PostgreSQL не завершился."""

    def __init__(self, host, error):
        self.host = host
        self.sqlstate = error.sqlstate
        super().__init__(type(error).__name__)


class PostgresStore:
    def __init__(self):
        self.write_host = environ["TECHSHOP_DB_WRITE_HOST"]
        self.read_host = environ["TECHSHOP_DB_READ_HOST"]
        self.write_connection = {
            "host": self.write_host, "user": "techshop_app", "password": environ["DB_APP_PASSWORD"],
        }
        self.read_connection = {
            "host": self.read_host, "user": "techshop_reader", "password": environ["DB_READ_PASSWORD"],
        }

    @contextmanager
    def connection(self, settings):
        try:
            with psycopg.connect(
                **settings, dbname="techshop", connect_timeout=2, row_factory=dict_row,
            ) as connection:
                yield connection
        except psycopg.Error as error:
            raise DatabaseUnavailable(settings["host"], error) from error

    def products(self):
        with self.connection(self.read_connection) as connection:
            return connection.execute(
                "SELECT id, category, name, detail, price, illustration FROM products ORDER BY display_order"
            ).fetchall()

    def insert_order(self, order_id, product_id, quantity):
        with self.connection(self.write_connection) as connection:
            return connection.execute(
                """
                INSERT INTO orders (order_id, product_id, product_name, quantity, amount_eur)
                SELECT %s, id, name, %s, price * %s FROM products WHERE id = %s
                RETURNING order_id, product_id, product_name, quantity, amount_eur, status
                """,
                (order_id, quantity, quantity, product_id),
            ).fetchone()

    def orders(self):
        with self.connection(self.read_connection) as connection:
            return connection.execute(
                """
                SELECT order_id, product_id, product_name, quantity, amount_eur, status
                FROM orders ORDER BY created_at DESC, order_id DESC LIMIT 100
                """
            ).fetchall()

    def get_order(self, order_id):
        with self.connection(self.read_connection) as connection:
            return connection.execute(
                """
                SELECT order_id, product_id, product_name, quantity, amount_eur, status
                FROM orders WHERE order_id = %s
                """,
                (order_id,),
            ).fetchone()
