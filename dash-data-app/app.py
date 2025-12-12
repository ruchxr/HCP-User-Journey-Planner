import os
import math
import time
from datetime import datetime
import numpy as np
import pandas as pd
import dash
from dash import dcc, html, Input, Output, State, ALL
import dash_bootstrap_components as dbc
from databricks import sql
from databricks.sdk.core import Config
from typing import Dict, List, Tuple
import threading
import json
from flask import request, jsonify
import requests as pyreq

app = dash.Dash(
    __name__,
    external_stylesheets=[
        dbc.themes.BOOTSTRAP,
        "https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.3/font/bootstrap-icons.css"
    ],
    suppress_callback_exceptions=True
)

server = app.server 

def _extract_user_from_headers(req: request) -> Dict[str, str]:
    email = (
        req.headers.get("X-Forwarded-Email")
        or req.headers.get("X-Forwarded-Preferred-Username")
        or req.headers.get("X-Forwarded-User")
    )
    ip = req.headers.get("X-Real-Ip") or req.remote_addr
    return {"email": email, "ip": ip}

@server.get("/whoami")
def whoami():
    data = _extract_user_from_headers(request)
    print("Request: ", data)
    server.logger.info(f"/whoami data: {data}")

    if not data.get("email"):
        try:
            ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
            data["email"] = ctx.userName().get()
        except Exception:
            pass

    return jsonify(data)

assert os.getenv("DATABRICKS_WAREHOUSE_ID")

def sqlQuery(query: str) -> pd.DataFrame:
    cfg = Config()
    with sql.connect(
        server_hostname=cfg.host,
        http_path="/sql/1.0/warehouses/fe6848c647ba73fa",
        credentials_provider=lambda: cfg.authenticate
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            return cursor.fetchall_arrow().to_pandas()

TARGET_CATALOG = os.getenv("DATABRICKS_CATALOG", "hive_metastore")
TARGET_SCHEMA = os.getenv("DATABRICKS_SCHEMA", "viiv_modd")

TABLE = "hive_metastore.viiv_modd.hcp_journey_planner"

RENAME_MAPS: Dict[str, Dict[str, str]] = {
    "apretude": {
        "CID": "cid",
        "NPI": "npi",
        "modd_customer_id": "modd_customer_id",
        "Marketability": "marketability",
        "Apretude ECL Tier": "apretude_ecl_tier",
        "Apretude EC Flag": "apretude_ec_flag",
        "Apretude Early Engager": "apretude_early_engager",
        "Apretude Adoption Segments": "apretude_adoption_segments",
        "Apretude Market Flag": "apretude_market_flag",
        "Apretude Persona": "apretude_persona",
        "Apretude Protect and Grow": "apretude_protect_and_grow",
        "Apretude 3_2_1": "apretude_3_2_1",
        "Apretude Campus Name": "apretude_campus_name",
        "Apretude Campus Priority": "apretude_campus_priority",
        "Apretude Campus CID": "apretude_campus_cid",
        "Last Apretude Rep Call": "last_apretude_rep_call",
        "Apretude Prescriber": "apretude_prescriber",
        "Apretude Target List": "apretude_target_list",
        "ZIP": "zip",
        "State": "state",
        "creator": "creator",
        "created_at": "created_at"
    },
    "cabenuva": {
        "CID": "cid",
        "NPI": "npi",
        "modd_customer_id": "modd_customer_id",
        "Marketability": "marketability",
        "Cabenuva ECL Tier": "cabenuva_ecl_tier",
        "Cabenuva Early Engager": "cabenuva_early_engager",
        "Cabenuva Adoption Segments": "cabenuva_adoption_segments",
        "Cabenuva Market Flag": "cabenuva_market_flag",
        "Cabenuva Persona": "cabenuva_persona",
        "Cabenuva 3_2_1": "cabenuva_3_2_1",
        "Cabenuva Campus Name": "cabenuva_campus_name",
        "Cabenuva Campus Priority": "cabenuva_campus_priority",
        "Cabenuva Campus CID": "cabenuva_campus_cid",
        "Last Cabenuva Rep Call": "last_cabenuva_rep_call",
        "Cabenuva Prescriber": "cabenuva_prescriber",
        "Cabenuva Target List": "cabenuva_target_list",
        "ZIP": "zip",
        "State": "state",
        "creator": "creator",
        "created_at": "created_at",
    },
    "dovato": {
        "CID": "cid",
        "NPI": "npi",
        "modd_customer_id": "modd_customer_id",
        "Marketability": "marketability",
        "Dovato Prescriber": "dovato_prescriber",
        "Dovato Early Engager": "dovato_early_engager",
        "Last Dovato Rep Call": "last_dovato_rep_call",
        "Dovato Persona": "dovato_persona",
        "Dovato Campus CID": "dovato_campus_cid",
        "Dovato Campus Name": "dovato_campus_name",
        "ECL Segmentation": "ecl_segmentation",
        "Dovato Target List": "dovato_target_list",
        "Triumeq Prescriber": "triumeq_prescriber",
        "Triumeq Switch": "triumeq_switch",
        "Triumeq Writers": "triumeq_writers",
        "ZIP": "zip",
        "State": "state",
        "creator": "creator",
        "created_at": "created_at"
    },
    "rukobia": {
        "CID": "cid",
        "NPI": "npi",
        "modd_customer_id": "modd_customer_id",
        "Marketability": "marketability",
        "Fostemsavir Tier": "fostemsavir_tier",
        "Rukobia Early Engager": "rukobia_early_engager",
        "Last Rukobia Rep Call": "last_rukobia_rep_call",
        "Fostemsavir Prescriber": "fostemsavir_prescriber",
        "Rukobia Target List": "rukobia_target_list",
        "ZIP": "zip",
        "State": "state",
        "creator": "creator",
        "created_at": "created_at"
    }
}

TARGET_COL_ORDER: Dict[str, List[str]] = {
    "apretude": [
        "cid","npi","modd_customer_id","marketability",
        "apretude_ecl_tier","apretude_ec_flag","apretude_early_engager",
        "apretude_adoption_segments","apretude_market_flag","apretude_persona",
        "apretude_protect_and_grow","apretude_3_2_1",
        "apretude_campus_name","apretude_campus_priority","apretude_campus_cid",
        "last_apretude_rep_call","apretude_prescriber","apretude_target_list",
        "zip","state","creator","created_at"
    ],
    "cabenuva": [
        "cid","npi","modd_customer_id","marketability",
        "cabenuva_ecl_tier","cabenuva_early_engager","cabenuva_adoption_segments",
        "cabenuva_market_flag","cabenuva_persona","cabenuva_3_2_1",
        "cabenuva_campus_name","cabenuva_campus_priority","cabenuva_campus_cid",
        "last_cabenuva_rep_call","cabenuva_prescriber","cabenuva_target_list",
        "zip","state","creator","created_at"
    ],
    "dovato": [
        "cid","npi","modd_customer_id","marketability",
        "dovato_prescriber","dovato_early_engager","last_dovato_rep_call",
        "dovato_persona","dovato_campus_cid","dovato_campus_name",
        "ecl_segmentation","dovato_target_list",
        "triumeq_prescriber","triumeq_switch","triumeq_writers",
        "zip","state","creator","created_at"
    ],
    "rukobia": [
        "cid","npi","modd_customer_id","marketability",
        "fostemsavir_tier","rukobia_early_engager","last_rukobia_rep_call",
        "fostemsavir_prescriber","rukobia_target_list",
        "zip","state","creator","created_at"
    ],
}

def to_nullable(v):
    if v is None:
        return None
    
    s = str(v).strip()
    if s == "" or s.upper() == '-NA-':
        return None
    
    return v

def normalise_types(df: pd.DataFrame) -> pd.DataFrame:
    for c in ["CID", "NPI", "modd_customer_id"]:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    
    return df

def prepare_brand_rows(brand_key: str, df: pd.DataFrame, creator_email: str):
    rename_map = RENAME_MAPS[brand_key]
    df2 = df.copy()

    df2["creator"] = creator_email
    df2["created_at"] = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

    df2.rename(columns=rename_map, inplace=True)

    cols = TARGET_COL_ORDER[brand_key]

    for c in cols:
        if c not in df2.columns:
            df2[c] = None
    
    df2 = df2[cols]

    df2 = df2.applymap(to_nullable)

    rows = [tuple(r) for r in df2.itertuples(index=False, name=None)]

    return cols, rows

def build_filter_json(
    brand_key,
    ap_filters,
    cab_filters,
    dov_filters,
    ruk_filters,
    shared_mkt,
    shared_state,
    shared_zip,
    creator_email
):
    created_ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

    all_filters = {
        "apretude": ap_filters or {},
        "cabenuva": cab_filters or {},
        "dovato": dov_filters or {},
        "rukobia": ruk_filters or {}
    }

    if brand_key != "multi":
        data_info = all_filters[brand_key]

    else:
        data_info = {
            "shared": {
                "Marketability": shared_mkt or [],
                "State": shared_state or [],
                "ZIP": shared_zip or []
            },
            "apretude": ap_filters or {},
            "cabenuva": cab_filters or {},
            "dovato": dov_filters or {},
            "rukobia": ruk_filters or {}
        }

    return {
        "creator": creator_email,
        "created_at": created_ts,
        "data_info": data_info
    }

def background_insert_json_filters(brand_key, json_obj):
    try:
        cfg = Config()

        with sql.connect(
            server_hostname=cfg.host,
            http_path="/sql/1.0/warehouses/fe6848c647ba73fa",
            credentials_provider=lambda: cfg.authenticate
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"insert into {TABLE} (creator, created_at, data_info) values (?, ?, ?)",
                    (json_obj["creator"], json_obj["created_at"], json.dumps(json_obj["data_info"]))
                )
        
        print(f"Inserted filter JSON for brand: {brand_key}")
    
    except Exception as e:
        print("ERROR inserting filter JSON: ", e)

idx_segment_mapping = {
    "2": "DOVATO",
    "5": "RUKOBIA",
    "6": "CABENUVA",
    "9": "APRETUDE"
}

apretude_df = sqlQuery("""
select cid as CID, max(npi_number) as NPI, modd_customer_id, max(marketability) as Marketability,
max(case when segment_name = 'Apretude ECL Tier' then segment_value else null end) as `Apretude ECL Tier`,
max(case when segment_name = 'Apretude EC Flag' then segment_value else null end) as `Apretude EC Flag`,
max(case when segment_name = 'Apretude Early Engager' then segment_value else null end) as `Apretude Early Engager`,
max(case when segment_name = 'Apretude Adoption Segments' then segment_value else null end) as `Apretude Adoption Segments`,
max(case when segment_name = 'Apretude Market Flag' then segment_value else null end) as `Apretude Market Flag`,
max(case when segment_name = 'Apretude Persona Tier' then segment_value else null end) as `Apretude Persona`,
max(case when segment_name = 'Apretude Protect and Grow' then segment_value else null end) as `Apretude Protect and Grow`,
max(case when segment_name = 'Apretude 3_2_1' then segment_value else null end) as `Apretude 3_2_1`,
max(case when segment_name = 'Apretude Campus Name' then segment_value else null end) as `Apretude Campus Name`,
max(case when segment_name = 'Apretude Campus Priority' then segment_value else null end) as `Apretude Campus Priority`,
max(case when segment_name = 'Apretude Campus CID' then segment_value else null end) as `Apretude Campus CID`,
max(case when segment_name = 'Last Apretude Rep Call' then segment_value else null end) as `Last Apretude Rep Call`,
max(case when segment_name = 'Apretude Prescriber' then segment_value else null end) as `Apretude Prescriber`,
max(case when segment_name = 'Apretude_Target_List' then segment_value else null end) as `Apretude Target List`,
max(zip_code) as `ZIP`, max(state) as `State`
from (
    select * from (
        select cp.cid, cp.npi_number, cp.marketability, cs.*, cp.zip_code, cp.state
        from (
            select modd_customer_id, segment_name, segment_value, brand_id
            from hive_metastore.viiv_modd.d_modd_customer_segments
            where brand_id = 9
        ) cs
        left join hive_metastore.viiv_modd.d_modd_customer_profile cp
            on cs.modd_customer_id = cp.modd_customer_id
        order by cs.modd_customer_id
    )
)
group by cid, modd_customer_id
having CID is not null
""")

cabenuva_df = sqlQuery("""
select cid as CID, max(npi_number) as NPI, modd_customer_id,max(marketability) as Marketability,
max(case when segment_name = 'Cabenuva ECL Tier' then segment_value else null end) as `Cabenuva ECL Tier`,
max(case when segment_name = 'Cabenuva Early Engager' then segment_value else null end) as `Cabenuva Early Engager`,
max(case when segment_name = 'Cabenuva Adoption Segments' then segment_value else null end) as `Cabenuva Adoption Segments`,
max(case when segment_name = 'Cabenuva Market Flag' then segment_value else null end) as `Cabenuva Market Flag`,
max(case when segment_name = 'Cabenuva Persona Tier' then segment_value else null end) as `Cabenuva Persona`,
max(case when segment_name = 'Cabenuva 3_2_1' then segment_value else null end) as `Cabenuva 3_2_1`,
max(case when segment_name = 'Cabenuva Campus Name' then segment_value else null end) as `Cabenuva Campus Name`,
max(case when segment_name = 'Cabenuva Campus Priority' then segment_value else null end) as `Cabenuva Campus Priority`,
max(case when segment_name = 'Cabenuva Campus CID' then segment_value else null end) as `Cabenuva Campus CID`,
max(case when segment_name = 'Last Cabenuva Rep Call' then segment_value else null end) as `Last Cabenuva Rep Call`,
max(case when segment_name = 'Cabenuva Prescriber' then segment_value else null end) as `Cabenuva Prescriber`,
max(case when segment_name = 'Cabenuva_Target_List' then segment_value else null end) as `Cabenuva Target List`,
max(zip_code) as `ZIP`, max(state) as `State`
from (
    select * from (
        select cp.cid, cp.npi_number, cp.marketability, cs.*, cp.zip_code, cp.state
        from (
            select modd_customer_id, segment_name, segment_value, brand_id
            from hive_metastore.viiv_modd.d_modd_customer_segments
            where brand_id = 6
        ) cs
        left join hive_metastore.viiv_modd.d_modd_customer_profile cp
            on cs.modd_customer_id = cp.modd_customer_id
        order by cs.modd_customer_id
    )
)
group by cid, modd_customer_id
having CID is not null
""")

dovato_df = sqlQuery("""
select cid as CID, max(npi_number) as NPI, modd_customer_id, max(marketability) as Marketability,
max(case when segment_name = 'Dovato Prescriber' then segment_value else null end) as `Dovato Prescriber`,
max(case when segment_name = 'Dovato Early Engager' then segment_value else null end) as `Dovato Early Engager`,
max(case when segment_name = 'Last Dovato Rep Call' then segment_value else null end) as `Last Dovato Rep Call`,
max(case when segment_name = 'Dovato Persona Tier' then segment_value else null end) as `Dovato Persona`,
max(case when segment_name = 'Dovato Campus CID' then segment_value else null end) as `Dovato Campus CID`,
max(case when segment_name = 'Dovato Campus Name' then segment_value else null end) as `Dovato Campus Name`,
max(case when segment_name = 'ECL Segmentation' then segment_value else null end) as `ECL Segmentation`,
max(case when segment_name = 'Dovato_Target_List' then segment_value else null end) as `Dovato Target List`,
max(case when segment_name = 'Triumeq Prescriber' then segment_value else null end) as `Triumeq Prescriber`,
max(case when segment_name = 'Triumeq Switch' then segment_value else null end) as `Triumeq Switch`,
max(case when segment_name = 'Triumeq Writers' then segment_value else null end) as `Triumeq Writers`,
max(zip_code) as `ZIP`, max(state) as `State`
from (
    select * from (
        select cp.cid, cp.npi_number, cp.marketability, cs.*, cp.zip_code, cp.state
        from (
            select modd_customer_id, segment_name, segment_value, brand_id
            from hive_metastore.viiv_modd.d_modd_customer_segments
            where brand_id in (1, 2)
        ) cs
        left join hive_metastore.viiv_modd.d_modd_customer_profile cp
            on cs.modd_customer_id = cp.modd_customer_id
        order by cs.modd_customer_id
    )
)
group by cid, modd_customer_id
having CID is not null
""")

rukobia_df = sqlQuery("""
select cid as CID, max(npi_number) as NPI, modd_customer_id,max(marketability) as Marketability,
max(case when segment_name = 'Fostemsavir Tier' then segment_value else null end) as `Fostemsavir Tier`,
max(case when segment_name = 'Rukobia Early Engager' then segment_value else null end) as `Rukobia Early Engager`,
max(case when segment_name = 'Last Rukobia Rep Call' then segment_value else null end) as `Last Rukobia Rep Call`,
max(case when segment_name = 'Fostemsavir Prescriber' then segment_value else null end) as `Fostemsavir Prescriber`,
max(case when segment_name = 'Rukobia_Target_List' then segment_value else null end) as `Rukobia Target List`,
max(zip_code) as `ZIP`, max(state) as `State`
from (
    select * from (
        select cp.cid, cp.npi_number, cp.marketability, cs.*, cp.zip_code, cp.state
        from (
            select modd_customer_id, segment_name, segment_value, brand_id
            from hive_metastore.viiv_modd.d_modd_customer_segments
            where brand_id = 5
        ) cs
        left join hive_metastore.viiv_modd.d_modd_customer_profile cp
            on cs.modd_customer_id = cp.modd_customer_id
        order by cs.modd_customer_id
    )
)
group by cid, modd_customer_id
having `CID` is not null
""")


apretude_df = apretude_df.fillna('-NA-')
cabenuva_df = cabenuva_df.fillna('-NA-')
dovato_df = dovato_df.fillna('-NA-')
rukobia_df = rukobia_df.fillna('-NA-')

def normalise_zip(zip_code: str):
    if zip_code != '-NA-' and len(zip_code) < 5:
        padding = ((5 - len(zip_code)) * "0") + zip_code
        return padding
    return zip_code

for df in [apretude_df, cabenuva_df, dovato_df, rukobia_df]:
    df['ZIP'] = df['ZIP'].astype(str).apply(normalise_zip)

def safe_sorted_unique(values):
    def keyer(x):
        try:
            return (0, float(x))
        except Exception:
            return (1, str(x).lower())
    return sorted(list({v for v in values if v is not None}), key=keyer)

def prepare_filter_options(df, mode):
    col_options = {}
    skip_cols = ["Marketability", "ZIP", "State"] if mode == "multi" else []
    for col in df.columns[3:]:
        if col in skip_cols:
            continue
        uv = df[col].dropna().unique().tolist()
        col_options[col] = safe_sorted_unique(uv)
    return col_options

def build_filter_cards(brand_name, col_options, mode):
    cards = []
    for i, (col, options_vals) in enumerate(col_options.items()):
        card = dbc.Card(
            dbc.CardBody([
                html.Div([
                    dbc.Row([
                        dbc.Col(html.H6(col.replace("_", " ")), width=10),
                        dbc.Col(
                            html.Div(
                                [html.Span(
                                    "i",
                                    style={
                                        "cursor": "pointer",
                                        "color": "gray",
                                        "fontSize": "12px",
                                        "fontWeight": "bold"
                                    }
                                )],
                                id=f'{brand_name}-info-icon-{i}',
                                style={
                                    "border": "2px solid gray",
                                    "borderRadius": "50%",
                                    "height": "15px",
                                    "width": "15px",
                                    "display": "flex",
                                    "justifyContent": "center",
                                    "alignItems": "center",
                                    "cursor": "pointer"
                                }
                            ),
                            width=2
                        )
                    ]),
                    dbc.Tooltip(
                        col.replace("_", " "),
                        target=f"{brand_name}-info-icon-{i}",
                        placement="top"
                    ),
                    dcc.Dropdown(
                        id={"type": f"dynamic-filter-{brand_name}", "index": col},
                        options=[
                            {"label": str(v).upper().replace("_", " "), "value": v}
                            for v in options_vals
                        ],
                        optionHeight=50,
                        value=['Yes'] if ("Target" in col and mode != "multi") else None,
                        multi=True,
                        className="form-input-control",
                        style={"border": "1px solid lightgray", "borderRadius": "5px"}
                    )
                ])
            ]),
            style={
                "marginTop": "15px",
                "marginBottom": "15px",
                "boxShadow": "0 1px 4px rgba(0,0,0,0.1)",
                "borderRadius": "8px"
            }
        )
        cards.append(dbc.Col(card, width=3))
    return dbc.Row(cards, justify="start")

def build_shared_filters(mode):
    return dbc.Card(
        [
            dbc.CardHeader(
                [
                    html.H5("Shared Filters", style={"display": "inline-block"}),
                    dbc.Button(
                        html.I(className="bi bi-chevron-down"),
                        id="collapse-button-shared",
                        color="gray",
                        n_clicks=0,
                        style={"float": "right", "fontWeight": "bold"}
                    ),
                ]
            ),
            dbc.Collapse(
                dbc.CardBody(
                    dbc.Row([
                        dbc.Col(
                            dcc.Dropdown(
                                id="shared-marketability",
                                options=[{"label": v, "value": v} for v in safe_sorted_unique(
                                    list(apretude_df["Marketability"].unique()) +
                                    list(cabenuva_df["Marketability"].unique()) +
                                    list(dovato_df["Marketability"].unique()) +
                                    list(rukobia_df["Marketability"].unique())
                                )],
                                multi=True,
                                placeholder="Select Marketability"
                            ),
                            width=3
                        ),
                        dbc.Col(
                            dcc.Dropdown(
                                id="shared-state",
                                options=[{"label": v, "value": v} for v in safe_sorted_unique(
                                    list(apretude_df["State"].unique()) +
                                    list(cabenuva_df["State"].unique()) +
                                    list(dovato_df["State"].unique()) +
                                    list(rukobia_df["State"].unique())
                                )],
                                multi=True,
                                placeholder="Select State"
                            ),
                            width=3
                        ),
                        dbc.Col(
                            dcc.Dropdown(
                                id="shared-zip",
                                options=[{"label": v, "value": v} for v in safe_sorted_unique(
                                    list(apretude_df["ZIP"].unique()) +
                                    list(cabenuva_df["ZIP"].unique()) +
                                    list(dovato_df["ZIP"].unique()) +
                                    list(rukobia_df["ZIP"].unique())
                                )],
                                multi=True,
                                placeholder="Select ZIP"
                            ),
                            width=3
                        ),
                    ])
                ),
                id="collapse-shared",
                is_open=False
            )
        ],
        style={"marginBottom": "20px", "padding": "10px"}
    )

def build_collapsible_brand_card(brand_key, title, mode):
    df = {
        "apretude": apretude_df,
        "cabenuva": cabenuva_df,
        "dovato": dovato_df,
        "rukobia": rukobia_df
    }[brand_key]

    return dbc.Card(
        [
            dbc.CardHeader([
                html.H5(title, style={"display": "inline-block"}),
                dbc.Button(
                    html.I(className="bi bi-chevron-down"),
                    id=f"collapse-button-{brand_key}",
                    color='gray',
                    n_clicks=0,
                    style={"float": "right", "fontWeight": "bold"}
                )
            ]),
            dbc.Collapse(
                build_filter_cards(brand_key, prepare_filter_options(df, mode), mode),
                id=f"collapse-{brand_key}",
                is_open=False
            )
        ],
        style={"marginBottom": "20px", "padding": "10px"}
    )

brand_map = {
    "2": ("dovato", dovato_df),
    "5": ("rukobia", rukobia_df),
    "6": ("cabenuva", cabenuva_df),
    "9": ("apretude", apretude_df)
}

app.layout = html.Div([
    dcc.Store(id="apretude-values-store", data={}),
    dcc.Store(id="cabenuva-values-store", data={}),
    dcc.Store(id="dovato-values-store", data={}),
    dcc.Store(id="rukobia-values-store", data={}),
    dcc.Store(id="filtered_df_store"),
    dcc.Store(id="filter-trigger"),  
    dcc.Store(id='whoami-store'),
    dcc.Interval(id="whoami-ping", interval=250, max_intervals=1),

    html.Div([
        dbc.Row([
            dbc.Col([
                dbc.Row([
                    dbc.Col(
                        html.Img(
                            src="https://i.ibb.co/gZMmw0vF/Vii-V-Logo.png",
                            style={"height": "60px", "width": "60px"}
                        ),
                        width=2,
                        style={
                            "display": "flex",
                            "alignItems": "center",
                            "justifyContent": "center",
                            "padding": "0px"
                        }
                    ),
                    dbc.Col(
                        html.H2(
                            "HCP User Journey Planner",
                            style={"color": "white", "fontWeight": "bold"}
                        ),
                        width=10,
                        style={
                            "display": "flex",
                            "alignItems": "center",
                            "justifyContent": "left",
                            "padding": "0px"
                        }
                    )
                ], style={"height": "100%"})
            ], width=6),
            dbc.Col([], width=6)
        ], style={"height": "100%", "width": "100%"})
    ], style={
        "width": "100%",
        "height": "80px",
        "backgroundColor": "#e40046",
        "position": "fixed",
        "top": "0",
        "left": "0",
        "zIndex": "2000",
        "paddingLeft": "28px"
    }),

    html.Div([
        html.Div([
            html.H3("Brand Selection"),
            html.P(""),
            dbc.RadioItems(
                id="mode-radio",
                options=[
                    {"label": "Apretude", "value": "9"},
                    {"label": "Cabenuva", "value": "6"},
                    {"label": "Dovato", "value": "2"},
                    {"label": "Rukobia", "value": "5"},
                    {"label": "Above Brand", "value": "multi"}
                ],
                value="9",
                inline=True,
                labelStyle={"fontWeight": "bold"}
            )
        ], style={
            "margin": "100px 45px 30px 45px",
            "border": "1px solid #ccc",
            "borderRadius": "5px",
            "padding": "15px 25px"
        }),

        html.Div([html.H4("User Journey Targeting Rules", style={"marginLeft": "45px"})]),

        html.Div(
            id="shared-filter-wrapper",
            children=build_shared_filters(mode="multi"),
            style={"display": "none"}
        ),

        dcc.Loading(
            id="filters-loading",
            type="circle",
            color="#e40046",
            children=html.Div([
                html.Div(
                    id="dynamic-main-filter-container",
                    style={"margin": "10px 45px 20px 45px"}
                ),
                html.Div(
                    id="multi-brand-container",
                    style={'margin': '20px 45px'}
                ),
            ])
        ),

        html.Hr(),
        html.Br(), html.Br(), html.Br(),

        html.Div([
            dbc.Row([
                dbc.Col([
                    dbc.Row([
                        dbc.Col([
                            html.H6("Records", style={"textAlign": "center", "marginBottom": "4px", "paddingBottom": "4px"}),
                            dcc.Loading(
                                id="count-loading",
                                type="circle",
                                color="#e40046",
                                style={
                                    "display": "inline-flex",
                                    "alignItems": "center",
                                    "justifyContent": "flex-start",
                                    "marginTop": "5px"
                                },
                                children=html.P(
                                    apretude_df[
                                        apretude_df['Apretude Target List'] == 'Yes'
                                    ]['CID'].nunique(),
                                    id="num-hcp",
                                    style={
                                        "fontWeight": "bold",
                                        "marginBottom": 0,
                                        "textAlign": "center",
                                        "minWidth": "40px"
                                    }
                                )
                            )
                        ], width=2, align="left"),
                        dbc.Col([], width=10, align="center")
                    ], align="center")
                ], width=7),
                dbc.Col([], width=1),
                dbc.Col([
                    dbc.Row([
                        dbc.Col(
                            dbc.Button(
                                "Reset Rules",
                                color="light",
                                className="white-button",
                                n_clicks=0,
                                id="reset_rules",
                                style={"fontWeight": "bold", "width": "100%"}
                            ),
                            width=4,
                            style={
                                "display": "flex",
                                "justifyContent": "center",
                                "alignItems": "center"
                            }
                        ),
                        dbc.Col([
                            dcc.Loading(
                                id="send-loading",
                                type="circle",
                                color="#e40046",
                                children=html.Div([
                                    dbc.Button(
                                        "Send to MODD",
                                        id='btn_send',
                                        n_clicks=0,
                                        color="danger",
                                        className="red-button",
                                        style={"fontWeight": "bold", "width": "100%"}
                                    ),
                                    html.Div(id="send-spinner-anchor")
                                ])
                            ),
                            dbc.Toast(
                                "Data sent successfully to MODD",
                                id="send_toast",
                                header="Transfer Complete",
                                icon="success",
                                duration=3000,
                                is_open=False,
                                style={
                                    "position": "fixed",
                                    "left": "45%",
                                    "bottom": "10%",
                                    "zIndex": 99999
                                }
                            ),
                            dcc.Download(id='send_data')
                        ], width=4, style={
                            "display": "flex",
                            "justifyContent": "center",
                            "alignItems": "center"
                        }),
                        dbc.Col([
                            dcc.Loading(
                                id="download-loading",
                                type="circle",
                                color="#e40046",
                                children=html.Div([
                                    dbc.Button(
                                        "Download CSV",
                                        id='btn_download',
                                        n_clicks=0,
                                        color="danger",
                                        className="red-button",
                                        style={"fontWeight": "bold", "width": "100%"}
                                    ),
                                    html.Div(id="download-spinner-anchor")
                                ])
                            ),
                            dbc.Toast(
                                "File downloaded successfully!",
                                id="download_toast",
                                header="Download Complete",
                                icon="success",
                                duration=3000,
                                is_open=False,
                                style={
                                    "position": "fixed",
                                    "left": "45%",
                                    "bottom": "10%",
                                    "zIndex": 99999
                                }
                            ),
                            dcc.Download(id='download_data')
                        ], width=4, style={
                            "display": "flex",
                            "justifyContent": "center",
                            "alignItems": "center"
                        })
                    ], style={
                        "display": "flex",
                        "alignItems": "center",
                        "justifyContent": "center",
                        "height": "100%"
                    })
                ], width=4)
            ])
        ], className="fixed-footer-container", style={
            "position": "fixed",
            "bottom": "0",
            "left": "0",
            "width": "100%",
            "backgroundColor": "white",
            "borderTop": "1px solid #ddd",
            "padding": "10px 20px",
            "zIndex": "1000",
            "boxShadow": "0 -2px 8px rgba(0,0,0,0.05)",
            "height": "80px"
        }),

        html.Div(id='hidden-div', style={"display": "none"})
    ])
])

@app.callback(
    Output("apretude-values-store", "data", allow_duplicate=True),
    Input({"type": "dynamic-filter-apretude", "index": ALL}, "value"),
    State({"type": "dynamic-filter-apretude", "index": ALL}, "id"),
    State("apretude-values-store", "data"),
    prevent_initial_call=True
)
def update_apretude_filters(values, ids, current_data):
    current_data = current_data or {}
    for val, id_ in zip(values, ids):
        if id_ is None:
            continue
        col = id_["index"]
        if not val:
            current_data.pop(col, None)
        else:
            current_data[col] = val
    return current_data

@app.callback(
    Output("cabenuva-values-store", "data", allow_duplicate=True),
    Input({"type": "dynamic-filter-cabenuva", "index": ALL}, "value"),
    State({"type": "dynamic-filter-cabenuva", "index": ALL}, "id"),
    State("cabenuva-values-store", "data"),
    prevent_initial_call=True
)
def update_cabenuva_filters(values, ids, current_data):
    current_data = current_data or {}
    for val, id_ in zip(values, ids):
        if id_ is None:
            continue
        col = id_["index"]
        if not val:
            current_data.pop(col, None)
        else:
            current_data[col] = val
    return current_data

@app.callback(
    Output("dovato-values-store", "data", allow_duplicate=True),
    Input({"type": "dynamic-filter-dovato", "index": ALL}, "value"),
    State({"type": "dynamic-filter-dovato", "index": ALL}, "id"),
    State("dovato-values-store", "data"),
    prevent_initial_call=True
)
def update_dovato_filters(values, ids, current_data):
    current_data = current_data or {}
    for val, id_ in zip(values, ids):
        if id_ is None:
            continue
        col = id_["index"]
        if not val:
            current_data.pop(col, None)
        else:
            current_data[col] = val
    return current_data

@app.callback(
    Output("rukobia-values-store", "data", allow_duplicate=True),
    Input({"type": "dynamic-filter-rukobia", "index": ALL}, "value"),
    State({"type": "dynamic-filter-rukobia", "index": ALL}, "id"),
    State("rukobia-values-store", "data"),
    prevent_initial_call=True
)
def update_rukobia_filters(values, ids, current_data):
    current_data = current_data or {}
    for val, id_ in zip(values, ids):
        if id_ is None:
            continue
        col = id_["index"]
        if not val:
            current_data.pop(col, None)
        else:
            current_data[col] = val
    return current_data

@app.callback(
    Output("filter-trigger", "data"),
    Input("mode-radio", "value"),
    Input("apretude-values-store", "data"),
    Input("cabenuva-values-store", "data"),
    Input("dovato-values-store", "data"),
    Input("rukobia-values-store", "data"),
    Input("shared-marketability", "value"),
    Input("shared-state", "value"),
    Input("shared-zip", "value"),
    prevent_initial_call=True
)
def trigger_filter(*_):
    return time.time()

@app.callback(
    Output("num-hcp", "children"),
    Output("filtered_df_store", "data"),
    Input("filter-trigger", "data"),
    State("mode-radio", "value"),
    State("apretude-values-store", "data"),
    State("cabenuva-values-store", "data"),
    State("dovato-values-store", "data"),
    State("rukobia-values-store", "data"),
    State("shared-marketability", "value"),
    State("shared-state", "value"),
    State("shared-zip", "value"),
    prevent_initial_call=True
)
def filter_all(
    _,
    mode,
    ap_filters,
    cab_filters,
    dov_filters,
    ruk_filters,
    shared_mkt,
    shared_state_vals,
    shared_zip_vals
):
    ctx = dash.callback_context
    t = time.time()
    ap_filters = ap_filters or {}
    cab_filters = cab_filters or {}
    dov_filters = dov_filters or {}
    ruk_filters = ruk_filters or {}

    shared_marketability = shared_mkt or []
    shared_state = shared_state_vals or []
    shared_zip = shared_zip_vals or []

    df_map = {
        "apretude": apretude_df,
        "cabenuva": cabenuva_df,
        "dovato": dovato_df,
        "rukobia": rukobia_df
    }

    filters_map = {
        "apretude": ap_filters,
        "cabenuva": cab_filters,
        "dovato": dov_filters,
        "rukobia": ruk_filters
    }

    if mode != "multi":
        brand_name, df = brand_map[mode]
        df_full = df.copy()

        active_filters = filters_map[brand_name]

        if not active_filters:
            return df_full['modd_customer_id'].nunique(), df_full.to_dict("records")

        mask = pd.Series(True, index=df_full.index)
        for col, selected in active_filters.items():
            mask &= df_full[col].isin(selected)

        filtered = df_full[mask]
        return filtered['modd_customer_id'].nunique(), filtered.to_dict("records")

    brand_order = ["apretude", "cabenuva", "dovato", "rukobia"]

    cid_sets = []
    brand_filtered_dfs = {}
    brand_selected_cols = {}

    for b in brand_order:
        df_full = df_map[b].copy()

        if shared_marketability:
            df_full = df_full[df_full["Marketability"].isin(shared_marketability)]
        if shared_state:
            df_full = df_full[df_full["State"].isin(shared_state)]
        if shared_zip:
            df_full = df_full[df_full["ZIP"].isin(shared_zip)]

        brand_filter_dict = filters_map[b] or {}
        brand_selected_cols[b] = list(brand_filter_dict.keys())

        if brand_filter_dict:
            mask = pd.Series(True, index=df_full.index)
            for col, selected in brand_filter_dict.items():
                mask &= df_full[col].isin(selected)
            df_full = df_full[mask]

        brand_filtered_dfs[b] = df_full
        cid_sets.append(set(df_full["CID"].unique()))

    if not cid_sets:
        return 0, []

    final_cids = set.intersection(*cid_sets) if cid_sets else set()

    if len(final_cids) == 0:
        return 0, []

    base = None

    for b in brand_order:
        df_slice = brand_filtered_dfs[b]
        df_slice = df_slice[df_slice["CID"].isin(final_cids)]

        cols = ["CID", "NPI"] + brand_selected_cols[b]
        cols = list(dict.fromkeys(cols))  # de-duplicate
        df_slice = df_slice[cols].drop_duplicates()

        if base is None:
            base = df_slice
        else:
            base = pd.merge(base, df_slice, on="CID", how="inner", suffixes=("", "_dup"))
            if "NPI_dup" in base.columns:
                base["NPI"] = base["NPI"].fillna(base["NPI_dup"])
                base = base.drop(columns=["NPI_dup"])

    base = base.drop_duplicates()

    return len(base), base.to_dict("records")

@app.callback(
    Output("send_data", "data"),
    Output("send_toast", "is_open"),
    Output("send-spinner-anchor", "children"),
    Input("btn_send", "n_clicks"),
    State("mode-radio", "value"),
    State("apretude-values-store", "data"),
    State("cabenuva-values-store", "data"),
    State("dovato-values-store", "data"),
    State("rukobia-values-store", "data"),
    State("shared-marketability", "value"),
    State("shared-state", "value"),
    State("shared-zip", "value"),
    State("whoami-store", "data"),
    prevent_initial_call = True
)
def send_to_modd(n_clicks, mode, ap_filters, cab_filters, dov_filters, ruk_filters, shared_mkt, shared_state, shared_zip, whoami):
    if not n_clicks:
        raise dash.exceptions.PreventUpdate

    print(whoami)

    if mode not in ["2", "5", "6", "9", "multi"]:
        return None, False, ""
    
    brand_key = {"2": "dovato", "5": "rukobia", "6": "cabenuva", "9": "apretude", "multi": "multi"}[mode]
    creator_email = (whoami or {}).get("email") or "unknown@domain"

    json_obj = build_filter_json(brand_key, ap_filters, cab_filters, dov_filters, ruk_filters, shared_mkt, shared_state, shared_zip, creator_email)

    threading.Thread(
        target=background_insert_json_filters,
        args=(brand_key, json_obj),
        daemon=True
    ).start()

    return None, True, ""

@app.callback(
    Output("download_data", "data"),
    Output("download_toast", "is_open"),
    Output("download-spinner-anchor", "children"),
    Input("btn_download", "n_clicks"),
    State("mode-radio", "value"),
    State("filtered_df_store", "data"),
    State("shared-marketability", "value"),
    State("shared-state", "value"),
    State("shared-zip", "value"),
    prevent_initial_call=True
)
def download_csv(n_clicks, mode, stored_data, shared_mkt, shared_state, shared_zip):
    if n_clicks is None:
        raise dash.exceptions.PreventUpdate

    shared_mkt = shared_mkt or []
    shared_state = shared_state or []
    shared_zip = shared_zip or []

    if stored_data is not None and len(stored_data) > 0:
        df = pd.DataFrame(stored_data)
        if mode == "multi":
            if shared_mkt:
                df["Marketability"] = ", ".join(shared_mkt)
            if shared_zip:
                df["ZIP"] = ", ".join(shared_zip)
            if shared_state:
                df["State"] = ", ".join(shared_state)
        return dcc.send_data_frame(df.to_csv, "filtered_data.csv", index=False), True, ""

    if mode == '2':
        df = dovato_df[dovato_df['Dovato Target List'] == 'Yes']
    elif mode == '5':
        df = rukobia_df[rukobia_df['Rukobia Target List'] == 'Yes']
    elif mode == '6':
        df = cabenuva_df[cabenuva_df['Cabenuva Target List'] == 'Yes']
    elif mode == '9':
        df = apretude_df[apretude_df['Apretude Target List'] == 'Yes']
    else:
        df = pd.concat(
            [apretude_df, cabenuva_df, dovato_df, rukobia_df],
            ignore_index=True
        )
        if shared_mkt:
            df["Marketability"] = ", ".join(shared_mkt)
        if shared_zip:
            df["ZIP"] = ", ".join(shared_zip)
        if shared_state:
            df["State"] = ", ".join(shared_state)

    return dcc.send_data_frame(df.to_csv, "filtered_data.csv", index=False), True, ""

@app.callback(
    Output("collapse-shared", "is_open"),
    Input("collapse-button-shared", "n_clicks"),
    State("collapse-shared", "is_open")
)
def toggle_shared_filters(btn, is_open):
    if btn:
        return not is_open
    return is_open

@app.callback(
    Output("collapse-apretude", "is_open"),
    Output("collapse-cabenuva", "is_open"),
    Output("collapse-dovato", "is_open"),
    Output("collapse-rukobia", "is_open"),
    Input("collapse-button-apretude", "n_clicks"),
    Input("collapse-button-cabenuva", "n_clicks"),
    Input("collapse-button-dovato", "n_clicks"),
    Input("collapse-button-rukobia", "n_clicks"),
    State("collapse-apretude", "is_open"),
    State("collapse-cabenuva", "is_open"),
    State("collapse-dovato", "is_open"),
    State("collapse-rukobia", "is_open")
)
def toggle_all_collapses(a, b, c, d, open_a, open_b, open_c, open_d):
    ctx = dash.callback_context
    if not ctx.triggered:
        return open_a, open_b, open_c, open_d

    btn_id = ctx.triggered[0]["prop_id"].split(".")[0]

    if btn_id == 'collapse-button-apretude':
        return not open_a, open_b, open_c, open_d
    if btn_id == 'collapse-button-cabenuva':
        return open_a, not open_b, open_c, open_d
    if btn_id == 'collapse-button-dovato':
        return open_a, open_b, not open_c, open_d
    if btn_id == 'collapse-button-rukobia':
        return open_a, open_b, open_c, not open_d

    return open_a, open_b, open_c, open_d

@app.callback(
    Output("dynamic-main-filter-container", "children"),
    Output("multi-brand-container", "children"),
    Input("mode-radio", "value")
)
def render_filter_id(mode):
    if mode != 'multi':
        brand_name, df = brand_map[mode]
        return build_filter_cards(
            brand_name,
            prepare_filter_options(df, mode),
            mode
        ), ""
    else:
        return "", [
            build_collapsible_brand_card("apretude", "Apretude Filters", mode),
            build_collapsible_brand_card("cabenuva", "Cabenuva Filters", mode),
            build_collapsible_brand_card("dovato", "Dovato Filters", mode),
            build_collapsible_brand_card("rukobia", "Rukobia Filters", mode)
        ]


import dash

@app.callback(
    Output({"type": "dynamic-filter-apretude", "index": ALL}, "value", allow_duplicate=True),
    Output({"type": "dynamic-filter-cabenuva", "index": ALL}, "value", allow_duplicate=True),
    Output({"type": "dynamic-filter-dovato", "index": ALL}, "value", allow_duplicate=True),
    Output({"type": "dynamic-filter-rukobia", "index": ALL}, "value", allow_duplicate=True),
    Output("apretude-values-store", "data", allow_duplicate=True),
    Output("cabenuva-values-store", "data", allow_duplicate=True),
    Output("dovato-values-store", "data", allow_duplicate=True),
    Output("rukobia-values-store", "data", allow_duplicate=True),
    Output("shared-marketability", "value", allow_duplicate=True),
    Output("shared-state", "value", allow_duplicate=True),
    Output("shared-zip", "value", allow_duplicate=True),
    Output("multi-brand-container", "children", allow_duplicate=True),
    Input("reset_rules", "n_clicks"),
    State("mode-radio", "value"),
    State({"type": "dynamic-filter-apretude", "index": ALL}, "id"),
    State({"type": "dynamic-filter-cabenuva", "index": ALL}, "id"),
    State({"type": "dynamic-filter-dovato", "index": ALL}, "id"),
    State({"type": "dynamic-filter-rukobia", "index": ALL}, "id"),
    prevent_initial_call=True
)
def reset_on_mode_change(n_clicks, mode, ap_ids, cab_ids, dov_ids, ruk_ids):
    if not n_clicks:
        raise dash.exceptions.PreventUpdate

    ap_ids  = ap_ids or []
    cab_ids = cab_ids or []
    dov_ids = dov_ids or []
    ruk_ids = ruk_ids or []

    def defaults_for(ids, set_yes=False):
        vals = []
        for id_ in ids:
            if id_ is None:
                vals.append(None)
                continue
            col = id_.get("index")
            if set_yes and col and ("Target" in col):
                vals.append(["Yes"])
            else:
                vals.append(None)
        return vals

    ap_store = {}
    cab_store = {}
    dov_store = {}
    ruk_store = {}

    shared_mkt = None
    shared_state = None
    shared_zip = None

    if mode == "9":       
        ap_vals  = defaults_for(ap_ids, set_yes=True)
        cab_vals = defaults_for(cab_ids, set_yes=False)
        dov_vals = defaults_for(dov_ids, set_yes=False)
        ruk_vals = defaults_for(ruk_ids, set_yes=False)
        multi_children = dash.no_update

    elif mode == "6":      
        ap_vals  = defaults_for(ap_ids, set_yes=False)
        cab_vals = defaults_for(cab_ids, set_yes=True)
        dov_vals = defaults_for(dov_ids, set_yes=False)
        ruk_vals = defaults_for(ruk_ids, set_yes=False)
        multi_children = dash.no_update

    elif mode == "2":      
        ap_vals  = defaults_for(ap_ids, set_yes=False)
        cab_vals = defaults_for(cab_ids, set_yes=False)
        dov_vals = defaults_for(dov_ids, set_yes=True)
        ruk_vals = defaults_for(ruk_ids, set_yes=False)
        multi_children = dash.no_update

    elif mode == "5":    
        ap_vals  = defaults_for(ap_ids, set_yes=False)
        cab_vals = defaults_for(cab_ids, set_yes=False)
        dov_vals = defaults_for(dov_ids, set_yes=False)
        ruk_vals = defaults_for(ruk_ids, set_yes=True)
        multi_children = dash.no_update

    elif mode == "multi":  
        ap_vals  = defaults_for(ap_ids, set_yes=False)
        cab_vals = defaults_for(cab_ids, set_yes=False)
        dov_vals = defaults_for(dov_ids, set_yes=False)
        ruk_vals = defaults_for(ruk_ids, set_yes=False)

        multi_children = [
            build_collapsible_brand_card("apretude", "Apretude Filters", "multi"),
            build_collapsible_brand_card("cabenuva", "Cabenuva Filters", "multi"),
            build_collapsible_brand_card("dovato",   "Dovato Filters",   "multi"),
            build_collapsible_brand_card("rukobia",  "Rukobia Filters",  "multi"),
        ]

    else:
        ap_vals  = defaults_for(ap_ids, set_yes=False)
        cab_vals = defaults_for(cab_ids, set_yes=False)
        dov_vals = defaults_for(dov_ids, set_yes=False)
        ruk_vals = defaults_for(ruk_ids, set_yes=False)
        multi_children = dash.no_update

    return (
        ap_vals, cab_vals, dov_vals, ruk_vals,
        ap_store, cab_store, dov_store, ruk_store,
        shared_mkt, shared_state, shared_zip,
        multi_children
    )

@app.callback(
    Output("reset_rules", "disabled"),
    Output("reset_rules", "style"),
    Input("mode-radio", "value"),
    prevent_initial_call=True
)
def toggle_reset_button(mode):
    if mode == "multi":
        return (
            True,  
            {
                "fontWeight": "bold",
                "width": "100%",
                "cursor": "not-allowed",
                "opacity": "0.6"
            }
        )
    return (
        False,  
        {
                "fontWeight": "bold",
                "width": "100%",
                "cursor": "pointer",
                "opacity": "1.0"
        }
    )

@app.callback(
    Output("whoami-store", "data"),
    Input("whoami-ping", "n_intervals")
)
def load_whoami(_):
    if _ is None:
        raise dash.exceptions.PreventUpdate
    try:
        resp = pyreq.get("http://127.0.0.1:8000/whoami", timeout=2)
        return resp.json()
    except Exception:
        return {"email": None, "ip": None}

@app.callback(
    Output("shared-filter-wrapper", "style"),
    Input("mode-radio", "value")
)
def show_shared_filters(mode):
    if mode == "multi":
        return {"display": "block", "margin": "10px 40px 10px 40px"}
    return {"display": "none"}


if __name__ == "__main__":
    app.run(debug=False)
