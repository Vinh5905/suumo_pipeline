from dagster import Definitions
from assets.bronze_layer import links_from_suumo_dataset, suumo_properties_dataset
from resources.minio_io_manager import MinIOIOManager
from resources.mysql_io_manager import MySQLIOManager

MYSQL_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "database": "suumo",
    "user": "admin",
    "password": "admin123",
}

MINIO_CONFIG = {
    "endpoint_url": "localhost:9000",
    "bucket": "warehouse",
    "aws_access_key_id": "minio",
    "aws_secret_access_key": "minio123",
}

defs = Definitions(
    assets=[
        links_from_suumo_dataset,
        suumo_properties_dataset
    ],
    resources={
        "minio_io_manager": MinIOIOManager(MINIO_CONFIG),
        "mysql_io_manager": MySQLIOManager(MYSQL_CONFIG),
    }
)