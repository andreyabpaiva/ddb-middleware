#!/bin/bash
set -e

echo "Starting DDB Node ${NODE_ID}..."

# Initialize MySQL data directory only on first run
if [ ! -d "/var/lib/mysql/mysql" ]; then
    echo "Initializing MySQL data directory..."
    mysqld --initialize-insecure --user=mysql --datadir=/var/lib/mysql
fi

# Always start MySQL temporarily and run setup (idempotent IF NOT EXISTS)
echo "Starting MySQL temporarily for setup..."
mysqld --user=mysql --datadir=/var/lib/mysql &
MYSQL_PID=$!

echo "Waiting for MySQL to be ready..."
for i in {1..30}; do
    if mysqladmin ping -h localhost --silent 2>/dev/null; then
        echo "MySQL is ready!"
        break
    fi
    echo "Waiting for MySQL... ($i/30)"
    sleep 2
done

echo "Running database setup script..."
/setup_node.sh

echo "Stopping temporary MySQL..."
kill $MYSQL_PID 2>/dev/null || true
wait $MYSQL_PID 2>/dev/null || true

echo "Starting supervisord..."
exec /usr/bin/supervisord -c /etc/supervisor/conf.d/supervisord.conf
