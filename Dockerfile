FROM ubuntu:22.04

# Non-interactive installation
ENV DEBIAN_FRONTEND=noninteractive

# Install system dependencies
RUN apt-get update && apt-get install -y \
    mysql-server \
    python3.11 \
    python3-pip \
    python3.11-venv \
    openssh-server \
    supervisor \
    gcc \
    default-libmysqlclient-dev \
    pkg-config \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Configure MySQL to bind to all interfaces
RUN sed -i 's/bind-address\s*=\s*127.0.0.1/bind-address = 0.0.0.0/' /etc/mysql/mysql.conf.d/mysqld.cnf

# Create MySQL runtime directory
RUN mkdir -p /var/run/mysqld && \
    chown mysql:mysql /var/run/mysqld && \
    chmod 755 /var/run/mysqld

# Configure SSH
RUN mkdir /var/run/sshd && \
    echo 'root:root' | chpasswd && \
    sed -i 's/#PermitRootLogin prohibit-password/PermitRootLogin yes/' /etc/ssh/sshd_config

# Create application directory
WORKDIR /app

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

# Copy application code
COPY . /app/

# Copy supervisord configuration
COPY supervisord.conf /etc/supervisor/conf.d/supervisord.conf

# Copy startup scripts
COPY entrypoint.sh /entrypoint.sh
COPY setup_node.sh /setup_node.sh
RUN chmod +x /entrypoint.sh /setup_node.sh

# Create log directories
RUN mkdir -p /var/log/supervisor \
    /var/log/mysql \
    /var/log/middleware \
    /app/logs

# Expose ports: SSH, MySQL, Middleware
EXPOSE 22 3306 5001 5002 5003

ENTRYPOINT ["/entrypoint.sh"]
