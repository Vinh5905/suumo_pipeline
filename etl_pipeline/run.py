from dagster import Definitions
from assets.bronze_layer import suumo_properties_dataset
from assets.silver_layer import silver_cleaned_duplicates, silver_filter_cols, silver_normalized_types, silver_parse_address, silver_fill_null, silver_cleaned_data
from assets.gold_layer import gold_rename_columns, gold_dim_building, gold_dim_station, gold_bridge_building_station, gold_dim_room, gold_dim_location, gold_dim_time, gold_fact_rent
from assets.warehouse import warehouse_dim_building, warehouse_dim_station, warehouse_bridge_building_station, warehouse_dim_room, warehouse_dim_location, warehouse_dim_time, warehouse_fact_rent
from resources.minio_io_manager import MinIOIOManager
from resources.mysql_io_manager import MySQLIOManager
from resources.psql_io_manager import PostgreSQLIOManager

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

PSQL_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "database": "suumo",
    "user": "admin",
    "password": "admin123",
}

defs = Definitions(
    assets=[
        suumo_properties_dataset,
        silver_cleaned_duplicates,
        silver_filter_cols,
        silver_normalized_types,
        silver_parse_address,
        silver_fill_null,
        silver_cleaned_data,
        gold_rename_columns,
        gold_dim_building, 
        gold_dim_station, 
        gold_bridge_building_station, 
        gold_dim_room, 
        gold_dim_location, 
        gold_dim_time,
        gold_fact_rent,
        warehouse_dim_building,
        warehouse_dim_station,
        warehouse_bridge_building_station,
        warehouse_dim_room,
        warehouse_dim_location,
        warehouse_dim_time,
        warehouse_fact_rent
    ],
    resources={
        "minio_io_manager": MinIOIOManager(MINIO_CONFIG),
        "mysql_io_manager": MySQLIOManager(MYSQL_CONFIG),
        "psql_io_manager": PostgreSQLIOManager(PSQL_CONFIG)
    }
)