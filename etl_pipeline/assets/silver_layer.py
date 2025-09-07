from dagster import asset, AssetExecutionContext, AssetIn, Output
import pandas as pd
import numpy as np
import re
import json


@asset(
    ins={
        'data': AssetIn(
            key=['bronze', 'suumo', 'bronze_suumo_properties'],
        )
    },
    key_prefix=['silver', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='silver',
    compute_kind='python'
)
def silver_cleaned_duplicates(
    context: AssetExecutionContext, 
    data: pd.DataFrame
) -> Output[pd.DataFrame]:
    context.log.info(f"Original rows: {len(data)}")

    # Remove duplicates based on SUUMO property code
    data_cleaned_dup = data.drop_duplicates(subset="SUUMO物件コード").reset_index(drop=True)

    context.log.info(f"Rows after removing duplicates: {len(data_cleaned_dup)}")

    return Output(
        data_cleaned_dup,
        metadata={
            "original_rows": len(data),
            "original_columns": [data.columns.to_list()],
            "rows_after_remove_dup": len(data_cleaned_dup),
        }
    )


@asset(
    ins={
        'data': AssetIn(
            key=['silver', 'suumo', 'silver_cleaned_duplicates'],
        )
    },
    key_prefix=['silver', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='silver',
    compute_kind='python'
)
def silver_filter_cols(
    context: AssetExecutionContext, 
    data: pd.DataFrame
) -> Output[pd.DataFrame]:
    # Select only relevant columns for Silver layer (market analysis dashboard).
    # Drop unused columns to reduce processing cost.
    keep_columns = [
        # Meta data
        "id",

        # Pricing
        "家賃", "管理費_共益費", "敷金", "礼金",
        
        # Room info
        "専有面積", "間取り", "階", "向き",
        
        # Building info
        "建物種別", "構造", "築年数", "階建", "総戸数",
        
        # Location
        "所在地", "駅徒歩",
        
        # Time info
        "情報更新日"
    ]

    data_filtered = data[[col for col in keep_columns if col in data.columns]].copy()

    return Output(
        data_filtered,
        metadata={
            "original_rows": len(data),
            "original_columns": [data.columns.to_list()],
            "keep_columns": data_filtered.columns.to_list()
        }
    )


def parse_money(x):
    try:
        x_str = str(x).replace(" ","")
        if x_str in ["", "なし", None, "NaN"]:
            return float("nan")

        # Match amount and unit
        match_re = re.match(r"([0-9.]+)(万円|千円|百円|円)?", x_str)
        if not match_re:
            return float("nan")

        amount, unit = match_re.groups()
        amount = float(amount)
        
        if unit == "万円":
            amount *= 10000
        elif unit == "千円":
            amount *= 1000
        elif unit == "百円":
            amount *= 100
        elif unit == "円" or unit is None:
            amount *= 1  # already in Yen
        
        return amount
    except:
        return float("nan")

def parse_area(x):
    try:
        if x in ["", "なし", None, "NaN"]:
            return float("nan")
        
        # Convert to string and remove 'm2' and spaces
        x_str = str(x).replace("m2", "").replace(" ", "")
        
        # Convert to float
        return float(x_str)
    except:
        return float("nan")

def parse_floor(x):
    try:
        if x in ["", "なし", None, "NaN"]:
            return float("nan")
        
        # Convert to string and remove '階' and spaces
        x_str = str(x).replace("階", "").replace(" ", "")
        
        # Convert to float
        return float(x_str)
    except:
        return float("nan")

def parse_direction(x):
    try:
        if x in ["", "なし", None, "NaN"]:
            return np.nan
        
        x_str = str(x).strip()
        # Check if it contains any valid direction
        for direction in ["東", "西", "南", "北"]:
            if direction in x_str:
                return x_str
            
        return np.nan  # no valid direction found
    except:
        return np.nan

def parse_units(x):
    try:
        if x in ["", "なし", None, "NaN"]:
            return float("nan")
        
        # Convert to string and remove '戸' and spaces
        x_str = str(x).replace("戸", "").replace(" ", "")
        
        # Convert to float
        return float(x_str)
    except:
        return float("nan")

def parse_building_age(x):
    try:
        if x in ["", "なし", None, "NaN"]:
            return float("nan")

        x_str = str(x).strip()

        # "新築" = 1 (maybe < 1)
        if "新築" in x_str:
            return 1.0

        # Type "築13年"
        m = re.match(r"築(\d+)年", x_str)
        if m:
            return float(m.group(1))

        return float("nan")
    except:
        return float("nan")

def extract_floors(x):
    try:
        if x in ["", "なし", None, "NaN"]:
            return pd.Series({"階建": np.nan, "地下": 0})
        
        if x in ["平屋"]:
            return pd.Series({"階建": 1, "地下": 0})
        
        x_str = str(x).strip()
        
        # 1. Check for underground floors: '地下N'
        underground_match = re.search(r"地下(\d+)", x_str)
        underground = int(underground_match.group(1)) if underground_match else 0
        
        # 2. Total floors above ground: '地上N階建' or 'N階建'
        above_match = re.search(r"(?:地上)?(\d+)階建", x_str)
        floors = int(above_match.group(1)) if above_match else np.nan
        
        return pd.Series({"階建": floors, "地下": underground})
    except:
        return pd.Series({"階建": np.nan, "地下": 0})

@asset(
    ins={
        'data': AssetIn(
            key=['silver', 'suumo', 'silver_filter_cols']
        )
    },
    key_prefix=['silver', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='silver',
    compute_kind='python'
)
def silver_normalized_types(
    context: AssetExecutionContext, 
    data: pd.DataFrame
) -> Output[pd.DataFrame]:
    # Pricing
    data["家賃"] = data["家賃"].apply(parse_money)
    data["管理費_共益費"] = data["管理費_共益費"].apply(parse_money)
    data["敷金"] = data["敷金"].apply(parse_money)
    data["礼金"] = data["礼金"].apply(parse_money)
    
    # Room info
    data["専有面積"] = data["専有面積"].apply(parse_area)
    data["階"] = data["階"].apply(parse_floor)
    data["向き"] = data["向き"].apply(parse_direction)

    # Building info
    data["築年数"] = data["築年数"].apply(parse_building_age)
    data["総戸数"] = data["総戸数"].apply(parse_units)
    floors_data = data['階建'].apply(extract_floors)
    data["階建"] = floors_data["階建"]
    data["地下"] = floors_data["地下"]

    # Datetime
    data["情報更新日"] = pd.to_datetime(data["情報更新日"], format="%Y/%m/%d")

    return Output(
        data,
        metadata={
            "original_rows": len(data),
            "original_columns": [data.columns.to_list()],
            "not_modified_columns": ["id", '間取り', '建物種別', '構造', "所在地", "駅徒歩"],
            "modified_columns": ['家賃', '管理費_共益費', '敷金', '礼金', '専有面積', '階', '向き', '築年数', '階建', '築年数'],
            "new_columns": ['地下']
        }
    )


def parse_address(addr: str):
    if not isinstance(addr, str):
        return {"都道府県": None, "市": None, '区': None, '町': None, '丁目': None}
    
    parsed_addr = re.match(r"""
        (?P<都道府県>.+?[都道府県])   # Prefecture: 都, 道, 府, 県
        (?P<市>.+?市)?               # City: kết thúc 市 (optional)
        (?P<区>.+?区)?               # Ward: kết thúc 区 (optional)
        (?P<町>.+?)                  # Town: tên phố/khu vực
        (?P<丁目>\d+)                 # Chome: số block
    """, addr, re.VERBOSE)
    
    if not parsed_addr:
        return {"都道府県": None, "市": None, '区': None, '町': None, '丁目': None}
    
    return parsed_addr.groupdict()

def parse_station(x: str):
    results = []
    if not isinstance(x, str):
        return results
    
    for line in x.strip().split("\n"):
        line = line.strip()
        if not line:
            continue

        parsed_station = re.match(r"(?P<線>.+?)\/(?P<駅>.+?駅)\s*歩(?P<徒歩分>\d+)分",x, re.VERBOSE)
    
        if parsed_station:
            extracted_data = parsed_station.groupdict()
            extracted_data["徒歩分"] = int(extracted_data["徒歩分"])
            results.append(extracted_data)
        else:
            results.append({"路線": None, "駅名": None, "徒歩分": None})
    
    return json.dumps(results, ensure_ascii=False)

@asset(
    ins={
        'data': AssetIn(
            key=['silver', 'suumo', 'silver_normalized_types']
        )
    },
    key_prefix=['silver', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='silver',
    compute_kind='python'
)
def silver_parse_address(
    context: AssetExecutionContext,
    data: pd.DataFrame
):
    # Address
    # parse address
    parsed_addr = data['所在地'].apply(parse_address)
    # expand dict to df
    parsed_addr_df = pd.DataFrame(parsed_addr.tolist(), index=data.index)
    # merge to original data
    parsed_data = pd.concat([data, parsed_addr_df], axis=1)

    # Station
    parsed_data['駅徒歩'] = parsed_data['駅徒歩'].apply(parse_station)

    context.log.info(parsed_data.loc[0])

    return Output(
        parsed_data,
        metadata={
            "original_rows": len(data),
            'original_columns': data.columns.to_list(),
            'after_parsed_addr_columns': parsed_data.columns.to_list()
        }
    )


@asset(
    ins={
        'data': AssetIn(
            key=['silver', 'suumo', 'silver_parse_address']
        )
    },
    key_prefix=['silver', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='silver',
    compute_kind='python'
)
def silver_fill_null(
    context: AssetExecutionContext,
    data: pd.DataFrame
):
    # Đếm số null trên mỗi cột
    null_summary = data.isna().sum()

    # Log chi tiết
    context.log.info("Null value summary:")
    for col, count in null_summary.items():
        context.log.info(f"{col}: {count} nulls")

    data['向き'] = data['向き'].fillna('なし')

    data['敷金'] = data['敷金'].fillna(0)
    data['礼金'] = data['礼金'].fillna(0)
    data['管理費_共益費'] = data['管理費_共益費'].fillna(0)

    data = data.dropna(subset=['階']) # so small (27) -> drop row
    data = data.drop(columns=['総戸数']) # null 50%

    return Output(
        data,
        metadata={
            "null_summary": null_summary.to_dict(),
            "rows": len(data),
            "columns": list(data.columns)
        }
    )


@asset(
    ins={
        'data': AssetIn(
            key=['silver', 'suumo', 'silver_fill_null']
        )
    },
    key_prefix=['silver', 'suumo'],
    io_manager_key='minio_io_manager',
    group_name='silver',
    compute_kind='python'
)
def silver_cleaned_data(
    context: AssetExecutionContext,
    data: pd.DataFrame
):
    return Output(
        data,
        metadata={
            "rows": len(data),
            "columns": list(data.columns),
            "note": "This is a cleaned data, prepared for gold layer !"
        }
    )