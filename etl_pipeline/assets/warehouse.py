from dagster import AssetExecutionContext, Output, asset, AssetIn, AssetOut
import pandas as pd

def create_postgres_asset(asset_name: str, gold_asset_key: list, table_name: str):
    @asset(
        name=f'warehouse_{asset_name}',
        ins={
            'data': AssetIn(
                key=gold_asset_key
            )
        },
        io_manager_key='psql_io_manager',
        key_prefix=['warehouse', 'suumo'],
        group_name='warehouse',
        compute_kind='postgresql'
    )
    def postgres_asset(
        context: AssetExecutionContext,
        data: pd.DataFrame
    ) -> Output[pd.DataFrame]:
        context.log.warning(f"Saving {len(data)} rows to PostgreSQL table warehouse.suumo.{table_name}")
        return Output(
            data,
            metadata={
                "table": table_name,
                "rows_count": len(data),
                "columns": data.columns.to_list()
            }
        )
    
    return postgres_asset

# Tạo từng asset riêng lẻ
warehouse_dim_building = create_postgres_asset(
    asset_name="dim_building",
    gold_asset_key=["gold", "suumo", "gold_dim_building"],
    table_name="dim_building"
)

warehouse_dim_room = create_postgres_asset(
    asset_name="dim_room",
    gold_asset_key=["gold", "suumo", "gold_dim_room"],
    table_name="dim_room"
)

warehouse_dim_location = create_postgres_asset(
    asset_name="dim_location",
    gold_asset_key=["gold", "suumo", "gold_dim_location"],
    table_name="dim_location"
)

warehouse_dim_station = create_postgres_asset(
    asset_name="dim_station",
    gold_asset_key=["gold", "suumo", "gold_dim_station"],
    table_name="dim_station"
)

warehouse_bridge_building_station = create_postgres_asset(
    asset_name="bridge_building_station",
    gold_asset_key=["gold", "suumo", "gold_bridge_building_station"],
    table_name="bridge_building_station"
)

warehouse_dim_time = create_postgres_asset(
    asset_name="dim_time",
    gold_asset_key=["gold", "suumo", "gold_dim_time"],
    table_name="dim_time"
)

warehouse_fact_rent = create_postgres_asset(
    asset_name="fact_rent",
    gold_asset_key=["gold", "suumo", "gold_fact_rent"],
    table_name="fact_rent"
)