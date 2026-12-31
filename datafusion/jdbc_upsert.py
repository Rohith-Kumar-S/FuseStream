"""Upsert into a PostgreSQL table on a key (the JDBC target's upsert option).

The table is created with explicit column types and the key as its primary key
(timestamps are `timestamptz`, never left to the JDBC writer). Each write goes
to a staging table, then one INSERT ... ON CONFLICT DO UPDATE merges it. Keys
are made unique first (DISTINCT ON), because PostgreSQL refuses an upsert that
touches the same row twice in one statement.
"""

import re

from window_join_stream import ddl


def safe_name(text):
    return re.sub(r"[^A-Za-z0-9_]", "_", text)


class JdbcUpsert:
    def __init__(self, spark, url, user, password, table, key):
        if not key:
            raise ValueError("the upsert target needs table key columns")
        self.spark, self.url, self.user, self.password = spark, url, user, password
        self.table, self.key = table, list(key)
        self.staging = f"{safe_name(table)}_stg_upsert"

    def connect(self):
        props = self.spark._jvm.java.util.Properties()
        props.setProperty("user", self.user)
        props.setProperty("password", self.password)
        return self.spark._jvm.org.postgresql.Driver().connect(self.url, props)

    def execute(self, statements, transaction=False):
        conn = self.connect()
        try:
            if transaction:
                conn.setAutoCommit(False)
            stmt = conn.createStatement()
            try:
                for sql in statements:
                    stmt.execute(sql)
            finally:
                stmt.close()
            if transaction:
                conn.commit()
        except Exception:
            if transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def ensure_table(self, schema):
        missing = [k for k in self.key if k not in schema.fieldNames()]
        if missing:
            raise ValueError(f"table key column(s) {missing} are not in the dataset "
                             f"(columns: {', '.join(schema.fieldNames())})")
        self.execute([
            ddl(self.table, schema, self.key, with_state_set=False),
            f"CREATE TABLE IF NOT EXISTS {self.staging} (LIKE {self.table} INCLUDING DEFAULTS)",
        ])

    def write(self, df):
        self.ensure_table(df.schema)
        self.execute([f"TRUNCATE {self.staging}"])
        (df.write.format("jdbc").option("url", self.url).option("user", self.user)
         .option("password", self.password).option("driver", "org.postgresql.Driver")
         .option("dbtable", self.staging).mode("append").save())
        cols = ", ".join(f'"{c}"' for c in df.columns)
        keys = ", ".join(f'"{k}"' for k in self.key)
        sets = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in df.columns if c not in self.key)
        action = f"DO UPDATE SET {sets}" if sets else "DO NOTHING"
        self.execute([
            f"INSERT INTO {self.table} ({cols}) SELECT DISTINCT ON ({keys}) {cols} FROM {self.staging} "
            f"ORDER BY {keys} ON CONFLICT ({keys}) {action}",
            f"TRUNCATE {self.staging}",
        ], transaction=True)

    def clear(self):
        """For a replay run: empty the table if it exists."""
        conn = self.connect()
        try:
            stmt = conn.createStatement()
            try:
                stmt.execute(f"DO $$ BEGIN IF to_regclass('{self.table}') IS NOT NULL THEN "
                             f"EXECUTE 'TRUNCATE {self.table}'; END IF; END $$")
            finally:
                stmt.close()
        finally:
            conn.close()

    def __call__(self, df, batch_id):
        """foreachBatch entry point."""
        self.write(df)
