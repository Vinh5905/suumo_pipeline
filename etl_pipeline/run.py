from dagster import Definitions
from assets.bronze_layer import suumo_properties_dataset
from assets.silver_layer import silver_cleaned_duplicates, silver_filter_cols, silver_normalized_types, silver_parse_address, silver_fill_null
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
        suumo_properties_dataset,
        silver_cleaned_duplicates,
        silver_filter_cols,
        silver_normalized_types,
        silver_parse_address,
        silver_fill_null
    ],
    resources={
        "minio_io_manager": MinIOIOManager(MINIO_CONFIG),
        "mysql_io_manager": MySQLIOManager(MYSQL_CONFIG),
    }
)