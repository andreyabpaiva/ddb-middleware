import logging
import time
import mysql.connector
from mysql.connector import pooling, Error
from typing import Any, List, Tuple, Optional, Dict
import os


class MySQLConnector:

    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        user: str = None,
        password: str = None,
        pool_name: str = "mypool",
        pool_size: int = 5
    ):
        
        self.host = host
        self.port = port
        self.database = database
        self.user = user or os.getenv('MYSQL_USER', 'ddb_user')
        self.password = password or os.getenv('MYSQL_PASSWORD', 'ddb_password')
        self.pool_name = pool_name
        self.pool_size = pool_size
        self.logger = logging.getLogger(__name__)
        self.connection_pool = None

        self._create_connection_pool()

    def _create_connection_pool(self, max_retries: int = 10, retry_delay: int = 3):

        for attempt in range(1, max_retries + 1):
            try:
                self.connection_pool = pooling.MySQLConnectionPool(
                    pool_name=self.pool_name,
                    pool_size=self.pool_size,
                    pool_reset_session=True,
                    host=self.host,
                    port=self.port,
                    database=self.database,
                    user=self.user,
                    password=self.password,
                    charset='utf8mb4',
                    autocommit=False,
                    connect_timeout=10
                )
                self.logger.info(f"Connection pool created for {self.host}:{self.port}/{self.database}")
                return

            except Error as e:
                self.logger.warning(f"Connection attempt {attempt}/{max_retries} failed: {e}")
                if attempt == max_retries:
                    self.logger.error(f"Failed to create connection pool after {max_retries} attempts")
                    raise
                time.sleep(retry_delay)

    def get_connection(self):

        try:
            return self.connection_pool.get_connection()
        except Error as e:
            self.logger.error(f"Error getting connection from pool: {e}")
            raise

    def execute_query(
        self,
        query: str,
        params: Tuple = None,
        fetch: bool = True,
        set_replicating: bool = False
    ) -> Tuple[bool, Any]:

        connection = None
        cursor = None

        try:
            connection = self.get_connection()
            cursor = connection.cursor(dictionary=True)

            if set_replicating:
                cursor.execute("SET @_replicating = 1")

            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)

            if fetch:
                result = cursor.fetchall()
                return True, result
            else:
                connection.commit()
                return True, cursor.rowcount

        except Error as e:
            self.logger.error(f"Database error executing query: {e}")
            if connection:
                connection.rollback()
            return False, str(e)

        except Exception as e:
            self.logger.error(f"Unexpected error executing query: {e}")
            if connection:
                connection.rollback()
            return False, str(e)

        finally:
            if set_replicating and cursor:
                try:
                    cursor.execute("SET @_replicating = 0")
                except Exception:
                    pass
            if cursor:
                cursor.close()
            if connection:
                connection.close()

    def execute_transaction(
        self,
        queries: List[Tuple[str, Optional[Tuple]]]
    ) -> Tuple[bool, Any]:

        connection = None
        cursor = None

        try:
            connection = self.get_connection()
            cursor = connection.cursor(dictionary=True)

            results = []

            for query, params in queries:
                if params:
                    cursor.execute(query, params)
                else:
                    cursor.execute(query)

                if query.strip().upper().startswith('SELECT'):
                    results.append(cursor.fetchall())
                else:
                    results.append(cursor.rowcount)

            connection.commit()
            return True, results

        except Error as e:
            self.logger.error(f"Transaction error: {e}")
            if connection:
                connection.rollback()
            return False, str(e)

        except Exception as e:
            self.logger.error(f"Unexpected transaction error: {e}")
            if connection:
                connection.rollback()
            return False, str(e)

        finally:
            if cursor:
                cursor.close()
            if connection:
                connection.close()

    def begin_transaction(self) -> Optional[Any]:

        try:
            connection = self.get_connection()
            connection.start_transaction()
            return connection
        except Error as e:
            self.logger.error(f"Error starting transaction: {e}")
            return None

    def commit_transaction(self, connection) -> bool:

        try:
            connection.commit()
            connection.close()
            return True
        except Error as e:
            self.logger.error(f"Error committing transaction: {e}")
            return False

    def rollback_transaction(self, connection) -> bool:

        try:
            connection.rollback()
            connection.close()
            return True
        except Error as e:
            self.logger.error(f"Error rolling back transaction: {e}")
            return False

    def test_connection(self) -> bool:

        try:
            connection = self.get_connection()
            cursor = connection.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
            cursor.close()
            connection.close()
            return True
        except Exception as e:
            self.logger.error(f"Connection test failed: {e}")
            return False

    def close_pool(self):
        self.logger.info("Connection pool closed")
