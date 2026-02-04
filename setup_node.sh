#!/bin/bash

echo "Setting up MySQL for Node ${NODE_ID}..."

# Set root password and configure root user
mysql -u root <<EOF
ALTER USER 'root'@'localhost' IDENTIFIED BY '${MYSQL_ROOT_PASSWORD}';
CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY '${MYSQL_ROOT_PASSWORD}';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION;
FLUSH PRIVILEGES;
EOF

# Create database and application user
mysql -u root -p${MYSQL_ROOT_PASSWORD} <<EOF
CREATE DATABASE IF NOT EXISTS ${MYSQL_DATABASE};
CREATE USER IF NOT EXISTS '${MYSQL_USER}'@'localhost' IDENTIFIED BY '${MYSQL_PASSWORD}';
CREATE USER IF NOT EXISTS '${MYSQL_USER}'@'%' IDENTIFIED BY '${MYSQL_PASSWORD}';
GRANT ALL PRIVILEGES ON ${MYSQL_DATABASE}.* TO '${MYSQL_USER}'@'localhost';
GRANT ALL PRIVILEGES ON ${MYSQL_DATABASE}.* TO '${MYSQL_USER}'@'%';
FLUSH PRIVILEGES;

USE ${MYSQL_DATABASE};

CREATE TABLE IF NOT EXISTS users (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS transactions_log (
    id INT AUTO_INCREMENT PRIMARY KEY,
    transaction_id VARCHAR(255) NOT NULL,
    query_type VARCHAR(50) NOT NULL,
    query_text TEXT NOT NULL,
    status VARCHAR(50) NOT NULL,
    node_id INT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS replication_log (
    id INT AUTO_INCREMENT PRIMARY KEY,
    source_node_id INT NOT NULL,
    target_node_id INT NOT NULL,
    query_text TEXT NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    status VARCHAR(50) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS replication_queue (
    id INT AUTO_INCREMENT PRIMARY KEY,
    query_text TEXT NOT NULL,
    status VARCHAR(20) DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DELIMITER //

DROP TRIGGER IF EXISTS trg_users_insert//
CREATE TRIGGER trg_users_insert AFTER INSERT ON users
FOR EACH ROW
BEGIN
    IF @_replicating IS NULL OR @_replicating = 0 THEN
        INSERT INTO replication_queue (query_text) VALUES (
            CONCAT("INSERT INTO users (name, email) VALUES ('", NEW.name, "', '", NEW.email, "')")
        );
    END IF;
END//

DROP TRIGGER IF EXISTS trg_users_update//
CREATE TRIGGER trg_users_update AFTER UPDATE ON users
FOR EACH ROW
BEGIN
    IF @_replicating IS NULL OR @_replicating = 0 THEN
        INSERT INTO replication_queue (query_text) VALUES (
            CONCAT("UPDATE users SET name = '", NEW.name, "', email = '", NEW.email, "' WHERE id = ", NEW.id)
        );
    END IF;
END//

DROP TRIGGER IF EXISTS trg_users_delete//
CREATE TRIGGER trg_users_delete AFTER DELETE ON users
FOR EACH ROW
BEGIN
    IF @_replicating IS NULL OR @_replicating = 0 THEN
        INSERT INTO replication_queue (query_text) VALUES (
            CONCAT("DELETE FROM users WHERE id = ", OLD.id)
        );
    END IF;
END//

DELIMITER ;
EOF

echo "MySQL setup complete for Node ${NODE_ID}!"
