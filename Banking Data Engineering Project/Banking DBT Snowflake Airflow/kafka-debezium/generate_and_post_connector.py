import os
import json
import requests
from dotenv import load_dotenv

load_dotenv()

mysql_host = os.getenv("MYSQL_HOST", "host.docker.internal")
mysql_port = os.getenv("MYSQL_PORT", "3306")
mysql_db = os.getenv("MYSQL_DATABASE", "mifos")
mysql_user = os.getenv("MYSQL_USER", "root")
mysql_password = os.getenv("MYSQL_PASSWORD", "")
server_id = os.getenv("MYSQL_SERVER_ID", "184054")
topic_prefix = os.getenv("MYSQL_TOPIC_PREFIX", "mifos_server")
tables = [t.strip() for t in os.getenv("MYSQL_TABLES", "").split(",") if t.strip()]

if not mysql_password:
    raise SystemExit("ERROR: Set MYSQL_PASSWORD in .env before registering the connector.")
if not tables:
    raise SystemExit("ERROR: Set MYSQL_TABLES in .env.")

table_include_list = ",".join(f"{mysql_db}.{t}" for t in tables)

connector_config = {
    "name": "mysql-mifos-connector",
    "config": {
        "connector.class": "io.debezium.connector.mysql.MySqlConnector",
        "tasks.max": "1",
        "database.hostname": mysql_host,
        "database.port": mysql_port,
        "database.user": mysql_user,
        "database.password": mysql_password,
        "database.server.id": server_id,
        "topic.prefix": topic_prefix,
        "database.include.list": mysql_db,
        "table.include.list": table_include_list,
        "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
        "schema.history.internal.kafka.topic": f"schema-changes.{mysql_db}",
        "snapshot.mode": "initial",
        "tombstones.on.delete": "false",
        "decimal.handling.mode": "double",
        "time.precision.mode": "connect",
        "include.schema.changes": "false",
    },
}

url = "http://localhost:8083/connectors"
headers = {"Content-Type": "application/json"}

response = requests.post(url, headers=headers, data=json.dumps(connector_config))

if response.status_code == 201:
    print(f"✅ Connector 'mysql-mifos-connector' created for {len(tables)} tables!")
elif response.status_code == 409:
    print("⚠️ Connector 'mysql-mifos-connector' already exists.")
else:
    print(f"❌ Failed to create connector ({response.status_code}): {response.text}")
