from dagster import asset, AssetExecutionContext, AssetIn, Output
import pandas as pd
import numpy as np
import json

# Mapping: old name → new name
COLUMN_RENAME_MAP = {
    "id": "id",
    "家賃": "rent_price",           #
    "管理費_共益費": "maintenance_fee",#
    "敷金": "deposit_shikikin",    #
    "礼金": "key_money_reikin",    #
    "専有面積": "exclusive_area_m2",#
    "間取り": "room_layout",       #
    "階": "floor_number",          #
    "向き": "direction",           #
    "建物種別": "building_type",    #
    "構造": "building_structure",  #
    "築年数": "building_age_years",#
    "階建": "total_floors",        #
    "所在地": "full_address",
    "駅徒歩": "station_access",    #
    "情報更新日": "last_update_date",#
    "地下": "total_basements",     #
    "都道府県": "prefecture",      #
    "市": "city",               #
    "区": "ward",               #
    "町": "town",               #
    "丁目": "chome"              #
}

@asset(
    ins={
        "data": AssetIn(
            key=["silver", "suumo", "silver_cleaned_data"]
        )
    },
    key_prefix=["gold", "suumo"],
    io_manager_key="minio_io_manager",
    group_name="gold",
    compute_kind="python"
)
def gold_rename_columns(
    context: AssetExecutionContext,
    data: pd.DataFrame
) -> Output[pd.DataFrame]:
    context.log.info(f"Original columns: {data.columns.tolist()}")

    # Rename theo mapping
    renamed_df = data.rename(columns=COLUMN_RENAME_MAP)

    context.log.info(f"Renamed columns: {renamed_df.columns.tolist()}")

    return Output(
        renamed_df,
        metadata={
            "original_columns": data.columns.tolist(),
            "renamed_columns": renamed_df.columns.tolist(),
            "row_count": len(renamed_df)
        }
    )



def categorize_age(x):
    try:
        if pd.isna(x):
            return None
        if x == 0:
            return "≤ 1 years"
        elif x <= 5:
            return "≤ 5 years"
        elif x <= 10:
            return "≤ 10 years"
        elif x <= 20:
            return "≤ 20 years"
        else:
            return "> 20 years"
    except:
        return None

@asset(
    ins={
        'data': AssetIn(key=['gold', 'suumo', 'gold_rename_columns'])
    },
    key_prefix=['gold', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='gold',
    compute_kind='python'
)
def gold_dim_building(context: AssetExecutionContext, data: pd.DataFrame) -> Output[pd.DataFrame]:
    df = data.copy()

    # Select building-related columns
    building_df = df[[
        "building_type",
        "building_structure",
        "total_floors",
        "total_basements",
        "building_age_years"
    ]].drop_duplicates().reset_index(drop=True)

    # Add surrogate key
    building_df.insert(0, "building_id", range(1, len(building_df) + 1))

    # Categorize building age
    building_df["building_age_category"] = building_df["building_age_years"].apply(categorize_age)

    context.log.info(f"dim_building created: {len(building_df)} rows")
    context.log.info(building_df.head(5).to_string())

    return Output(
        building_df,
        metadata={
            "columns": building_df.columns.tolist(),
            "rows": len(building_df)
        }
    )



@asset(
    ins={"data": AssetIn(key=["gold", "suumo", "gold_rename_columns"])},
    key_prefix=["gold", "suumo"],
    group_name="gold",
    io_manager_key="minio_io_manager",
    compute_kind="python"
)
def gold_dim_station(context: AssetExecutionContext, data: pd.DataFrame) -> Output[pd.DataFrame]:
    station_records = []
    for idx, stations in data['station_access'].items():
        stations_list = json.loads(stations)

        if not isinstance(stations_list, list):
            continue

        for st in stations_list:
            station_records.append({
                "line_name": st.get("線"),
                "station_name": st.get("駅"),
            })
    
    station_df = pd.DataFrame(station_records).drop_duplicates().reset_index(drop=True)
    station_df.insert(0, "station_id", range(1, len(station_df) + 1))

    context.log.info(f"dim_station: {len(station_df)} stations created")
    context.log.info(station_df.head(5).to_string())

    return Output(
        station_df,
        metadata={
            "columns": station_df.columns.tolist(),
            "rows": len(station_df)
        }
    )


@asset(
    ins={
        "data": AssetIn(
            key=["gold", "suumo", "gold_rename_columns"]  # hoặc silver nếu bạn build từ đó
        ),
        "dim_station": AssetIn(
            key=["gold", "suumo", "gold_dim_station"]
        ),
        "dim_building": AssetIn(
            key=["gold", "suumo", "gold_dim_building"]
        ),
    },
    key_prefix=["gold", "suumo"],
    io_manager_key="minio_io_manager",
    group_name="gold",
    compute_kind="python",
)
def gold_bridge_building_station(
    context: AssetExecutionContext,
    data: pd.DataFrame,
    dim_station: pd.DataFrame,
    dim_building: pd.DataFrame
) -> Output[pd.DataFrame]:
    # Lookup tables
    building_lookup = dim_building.set_index(
        ["building_type", "building_structure", "total_floors", "total_basements", "building_age_years"]
    )["building_id"].to_dict()

    station_lookup = dim_station.set_index(["line_name", "station_name"])["station_id"].to_dict()

    bridge_rows = []
    for idx, row in data.iterrows():
        key_building = (row["building_type"], row["building_structure"], row["total_floors"], row["total_basements"], row["building_age_years"])
        building_id = building_lookup.get(key_building)

        stations_list = json.loads(row["station_access"])

        if isinstance(stations_list, list):
            for st in stations_list:
                key_station = (st.get("線"), st.get("駅"))
                station_id = station_lookup.get(key_station)
                bridge_rows.append({
                    "building_id": building_id,
                    "station_id": station_id,
                    "walk_minutes": st.get("徒歩分")
                })

    bridge_df = pd.DataFrame(bridge_rows)

    context.log.info(f"Bridge size: {len(bridge_df)}")
    context.log.info(bridge_df.head(5).to_string())

    return Output(
        bridge_df,
        metadata={
            "columns": bridge_df.columns.tolist(),
            "rows": len(bridge_df)
        }
    )


@asset(
    ins={"data": AssetIn(key=["gold", "suumo", "gold_rename_columns"])},
    key_prefix=["gold", "suumo"],
    group_name="gold",
    io_manager_key="minio_io_manager",
    compute_kind="python"
)
def gold_dim_room(context: AssetExecutionContext, data: pd.DataFrame)  -> Output[pd.DataFrame]:
    # Select room-related columns
    room_df = data[[
        "room_layout",
        "direction",
        "floor_number"
    ]].drop_duplicates().reset_index(drop=True)
    
    # Add surrogate key
    room_df.insert(0, "room_id", range(1, len(room_df) + 1))
    
    context.log.info(f"dim_room created with {len(room_df)} records")
    context.log.info(room_df.head(5).to_string())
    
    return Output(
        room_df,
        metadata={
            "columns": room_df.columns.tolist(),
            "rows": len(room_df)
        }
    )


@asset(
    ins={"data": AssetIn(key=["gold", "suumo", "gold_rename_columns"])},
    key_prefix=["gold", "suumo"],
    io_manager_key="minio_io_manager",
    group_name="gold",
    compute_kind="python"
)
def gold_dim_location(context: AssetExecutionContext, data: pd.DataFrame) -> Output[pd.DataFrame]:
    location_df = data[[
        "prefecture", "city", "ward", "town", "chome"
    ]].drop_duplicates().reset_index(drop=True)

    location_df.insert(0, "location_id", range(1, len(location_df) + 1))

    context.log.info(f"dim_locationn created with {len(location_df)} records")
    context.log.info(location_df.head(5).to_string())

    return Output(
        location_df,
        metadata={
            "columns": location_df.columns.tolist(),
            "rows": len(location_df)
        }
    )


@asset(
    ins={"data": AssetIn(key=["gold", "suumo", "gold_rename_columns"])},
    key_prefix=["gold", "suumo"],
    io_manager_key="minio_io_manager",
    group_name="gold",
    compute_kind="python"
)
def gold_dim_time(
    context: AssetExecutionContext,
    data: pd.DataFrame
) -> Output[pd.DataFrame]:
    df = data.copy()

    time_df = (
        df[["last_update_date"]]
        .drop_duplicates()
        .reset_index(drop=True)
    )

    time_df["date_id"] = time_df.index + 1
    time_df["year"] = time_df["last_update_date"].dt.year
    time_df["month"] = time_df["last_update_date"].dt.month
    time_df["day"] = time_df["last_update_date"].dt.day
    time_df["weekday"] = time_df["last_update_date"].dt.weekday  # 0=Monday -> 6: Sunday

    # date_id first
    time_df = time_df[
        ["date_id", "last_update_date", "year", "month", "day", "weekday"]
    ]

    context.log.info(f"dim_time created with {len(time_df)} records")
    context.log.info(time_df.head(5).to_string())

    return Output(
        time_df,
        metadata={
            "columns": time_df.columns.tolist(),
            "rows": len(time_df)
        }
    )


@asset(
    ins={
        'data': AssetIn(
            key=['gold', 'suumo', 'gold_rename_columns']
        ),
        'dim_building': AssetIn(
            key=['gold', 'suumo', 'gold_dim_building']
        ),
        'dim_room': AssetIn(
            key=['gold', 'suumo', 'gold_dim_room']
        ),
        'dim_location': AssetIn(
            key=['gold', 'suumo', 'gold_dim_location']
        ),
        'dim_time': AssetIn(
            key=['gold', 'suumo', 'gold_dim_time']
        )
    },
    key_prefix=['gold', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='gold',
    compute_kind='python'
)
def gold_fact_rent(
    context: AssetExecutionContext,
    data: pd.DataFrame,
    dim_building: pd.DataFrame,
    dim_room: pd.DataFrame,
    dim_location: pd.DataFrame,
    dim_time: pd.DataFrame
) -> Output[pd.DataFrame]:
    # Lookup tables
    building_lookup = dim_building.set_index(
        [
            "building_type",
            "building_structure",
            "total_floors",
            "total_basements",
            "building_age_years"
        ]
    )["building_id"].to_dict()

    room_lookup = dim_room.set_index(
        ["room_layout", "direction", "floor_number"]
    )["room_id"].to_dict()

    location_lookup = dim_location.set_index(
        ["prefecture", "city", "ward", "town", "chome"]
    )["location_id"].to_dict()

    time_lookup = dim_time.set_index(
        ["last_update_date"]
    )["date_id"].to_dict()


    # Map to fact
    fact_df = pd.DataFrame({
        # ID data
        "id": data["id"],

        # ID from dim table map to fact
        "building_id": data.apply(
            lambda row: building_lookup.get(
                (row["building_type"], row["building_structure"], row["total_floors"], row["total_basements"], row["building_age_years"])
            ),
            axis=1
        ),
        "room_id": data.apply(
            lambda row: room_lookup.get(
                (row["room_layout"], row["direction"], row["floor_number"])
            ),
            axis=1
        ),
        "location_id": data.apply(
            lambda row: location_lookup.get(
                (row["prefecture"], row["city"], row["ward"], row["town"], row["chome"])
            ),
            axis=1
        ),
        "date_id": data["last_update_date"].map(time_lookup),
        
        # Measures
        "rent_price": data["rent_price"],
        "maintenance_fee": data["maintenance_fee"],
        "deposit_shikikin": data["deposit_shikikin"],
        "key_money_reikin": data["key_money_reikin"],
        "exclusive_area_m2": data["exclusive_area_m2"],
    })

    context.log.info(f"fact_rent created with {len(fact_df)} records")
    context.log.info(fact_df.head(5).to_string())

    return Output(
        fact_df, 
        metadata={
            "columns": fact_df.columns.tolist(),
            "rows": len(fact_df)
        }
    )
