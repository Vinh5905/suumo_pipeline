from dagster import asset, OutputContext, Output, AssetExecutionContext
import pandas as pd
from resources.mysql_io_manager import MySQLIOManager

# Ingest list of tables from MySQL -> MinIO (bronze/suumo/<table_name>)
ls_tables = [
    "suumo_properties"
]

def create_bronze_asset(table_name):
    @asset(
        name=f'bronze_{table_name}',
        required_resource_keys={'mysql_io_manager'},
        key_prefix=['bronze', 'suumo'],
        compute_kind='mysql',
        group_name='bronze',
        io_manager_key='minio_io_manager'
    )
    def bronze_asset(context: AssetExecutionContext) -> Output[pd.DataFrame]:
        sql_request = f'SELECT * FROM {table_name}'
        pd_data = context.resources.mysql_io_manager.extract_data(sql_request)
        context.log.warning(f'Extracted {len(pd_data)} rows successfully from {table_name}!!')
        return Output(
            pd_data,
            metadata={
                'table': table_name,
                'rows_count': len(pd_data)
            }
        )
    
    return bronze_asset

# Bronze datasets
suumo_properties_dataset = create_bronze_asset('suumo_properties')