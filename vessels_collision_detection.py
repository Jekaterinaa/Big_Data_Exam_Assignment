"""
AIS Vessel Collision Detection

This script ingests AIS data files and identifies potential collisions between vessels.
It leverages PySpark for scalable spatial and kinematic data processing and filters
out irrelevant points (like docked or rescue vessels). Results, including geographical 
interactive and static maps, are generated for top collision events.
"""

import os
import math
import logging
from datetime import timedelta
import pandas as pd
import folium
import matplotlib.pyplot as plt

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType
from pyspark.sql.window import Window

# Set JAVA_HOME dynamically for local VSCode running
os.environ["JAVA_HOME"] = "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"

# --- Fixed Configuration ---
DATA_PATH = os.environ.get("DATA_PATH", "aisdk-2021-12/*.csv")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "output")

AOI_LAT = 55.225000
AOI_LON = 14.245000
RADIUS_NM = 50.0

START_DATE = "2021-12-01"
END_DATE   = "2021-12-31 23:59:59"

COLLISION_DIST_NM = 0.1
MAX_SPEED_KNOTS   = 50.0
TRANSIT_SPEED_MIN = 5.0
MIN_STATIONARY_MOVEMENT_DEG = 0.005
GPS_JUMP_NM       = 5.0
BUCKET_SIZE_DEG   = 0.15

RESCUE_KEYWORDS = ["KBV", "RESCUE", "SAR", "PILOT", "TUG", "SPARBANKEN", "SJÖMANSHUSET", "KUSTBEVAKNING", "LIFEGUARD", "SVITZER", "SOUND", "FRIGGA"]
EXCLUDED_NAV_STATUSES = ["At anchor", "Moored", "Aground", "Not under command"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)


def haversine_expr(lat1, lon1, lat2, lon2):
    """
    PySpark Column expression for Haversine distance in Nautical Miles.
    
    Args:
        lat1 (Column): Latitude of the first point.
        lon1 (Column): Longitude of the first point.
        lat2 (Column): Latitude of the second point.
        lon2 (Column): Longitude of the second point.
        
    Returns:
        Column: The distance between the points in nautical miles.
    """
    lat1_r, lon1_r = F.radians(lat1), F.radians(lon1)
    lat2_r, lon2_r = F.radians(lat2), F.radians(lon2)
    dlat = lat2_r - lat1_r
    dlon = lon2_r - lon1_r
    a = F.sin(dlat/2)**2 + F.cos(lat1_r)*F.cos(lat2_r)*F.sin(dlon/2)**2
    # R * c, where Earth R in NM = 3440.065
    return F.lit(3440.065) * 2 * F.asin(F.least(F.lit(1.0), F.sqrt(a)))


def calculate_coarse_bbox(lat, lon, radius_nm):
    """
    Calculates Lat/Lon coarse bounding box limits based on a center radius in NM.
    
    Args:
        lat (float): Latitude of the center point.
        lon (float): Longitude of the center point.
        radius_nm (float): Radius around the center to include in the bounding box (nautical miles).
        
    Returns:
        tuple: (min_lat, max_lat, min_lon, max_lon) representing the bounding box coordinates.
    """
    lat_delta = radius_nm / 60.0
    lon_delta = radius_nm / (60.0 * math.cos(math.radians(lat)))
    return (lat - lat_delta, lat + lat_delta, lon - lon_delta, lon + lon_delta)


def main():
    """
    Main execution pipeline for exact-second vessel collision detection.
    It provisions Spark, ingests and filters raw AIS data points spatially,
    and groups pings into exact second matching bins. Top collisions are
    subsequently visualized and saved to disk.
    """
    # 4g driver memory is safe for 16GB total RAM
    spark = SparkSession.builder \
        .appName("Refactored-AIS-Collision") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "100") \
        .master("local[*]") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # ==============================================================================
    # PHASE 1: INGESTION, VALIDATION & TEMPORAL SCOPING
    # ==============================================================================
    log.info("Phase 1: Ingesting and validting data...")
    # Using header=True, inferSchema=False, selecting directly what we need
    df_raw = spark.read.csv(DATA_PATH, header=True, inferSchema=False)
    
    df_clean = df_raw.select(
        F.col("# Timestamp").alias("raw_ts"),
        F.col("MMSI").cast(LongType()).alias("mmsi"),
        F.col("Latitude").cast(DoubleType()).alias("lat"),
        F.col("Longitude").cast(DoubleType()).alias("lon"),
        F.col("SOG").cast(DoubleType()).alias("sog"),
        F.col("Name").alias("ship_name"),
        F.col("Navigational status").alias("nav_status")
    ).dropna(subset=["raw_ts", "mmsi", "lat", "lon"])
    
    # Parse timestamp safely ("dd/MM/yyyy HH:mm:ss")
    df_clean = df_clean.withColumn("ts", F.to_timestamp("raw_ts", "dd/MM/yyyy HH:mm:ss")) \
                       .dropna(subset=["ts"]) \
                       .drop("raw_ts")
                       
    # Validate domains and apply specific speed filter
    df_clean = df_clean.filter(
        (F.col("ts").between(START_DATE, END_DATE)) &
        (F.col("mmsi").between(100000000, 999999999)) &
        (F.col("lat").between(-90, 90)) &
        (F.col("lon").between(-180, 180)) &
        (F.col("sog").isNotNull()) & 
        (F.col("sog").between(TRANSIT_SPEED_MIN, MAX_SPEED_KNOTS))
    )
    
    # Filter out rescue/patrol vessels
    name_block = F.lit(False)
    for kw in RESCUE_KEYWORDS:
        name_block = name_block | F.upper(F.col("ship_name")).contains(kw)
    df_clean = df_clean.filter(~name_block)

    # Filter out specific navigational statuses
    df_clean = df_clean.filter(
        ~F.col("nav_status").isin(EXCLUDED_NAV_STATUSES)
    )

    # ==============================================================================
    # PHASE 2: SPATIAL OPTIMIZATION & KINEMATIC CLEANING
    # ==============================================================================
    log.info("Phase 2: Spatial filtering and kinematic screening...")
    
    min_lat, max_lat, min_lon, max_lon = calculate_coarse_bbox(AOI_LAT, AOI_LON, RADIUS_NM)
    
    # Coarse Box -> Haversine Circle
    df_spatial = df_clean.filter(
        F.col("lat").between(min_lat, max_lat) & 
        F.col("lon").between(min_lon, max_lon)
    ).withColumn("dist_to_center", haversine_expr(F.lit(AOI_LAT), F.lit(AOI_LON), F.col("lat"), F.col("lon"))) \
     .filter(F.col("dist_to_center") <= RADIUS_NM) \
     .drop("dist_to_center")
     
    # Deduplicate strictly on exact identical time+mmsi ping
    w_dedup = Window.partitionBy("mmsi", "ts").orderBy("ts")
    df_spatial = df_spatial.withColumn("rn", F.row_number().over(w_dedup)).filter(F.col("rn") == 1).drop("rn")

    # Kinematic cleaning via Window
    w_vessel = Window.partitionBy("mmsi")
    w_order = w_vessel.orderBy("ts")
    
    df_kinematic = df_spatial \
        .withColumn("prev_lat", F.lag("lat").over(w_order)) \
        .withColumn("prev_lon", F.lag("lon").over(w_order)) \
        .withColumn("step_dist", F.when(F.col("prev_lat").isNotNull(), 
                                        haversine_expr(F.col("lat"), F.col("lon"), F.col("prev_lat"), F.col("prev_lon"))) \
                                  .otherwise(F.lit(0.0))) \
        .filter(F.col("step_dist") <= GPS_JUMP_NM) \
        .drop("prev_lat", "prev_lon", "step_dist")
        
    # Cache the aggressively filtered and cleaned dataset
    df_cached = df_kinematic.cache()
    record_count = df_cached.count()
    log.info(f"Cached {record_count} active transit records within the AOI.")

    # ==============================================================================
    # PHASE 3: COLLISION DETECTION ENGINE
    # ==============================================================================
    log.info("Phase 3: Finding exact-second collisions using grid-expansion join...")
    
    # 1. Bucket assignation - Place points into distinct spatial grids to limit joining permutations
    df_buckets = (df_cached
          .withColumn("bucket_lat",
                      (F.floor(F.col("lat") / BUCKET_SIZE_DEG)
                       .cast(IntegerType())))
          .withColumn("bucket_lon",
                      (F.floor(F.col("lon") / BUCKET_SIZE_DEG)
                       .cast(IntegerType())))
    )
    
    a = df_buckets.alias("a")
    b = df_buckets.alias("b")

    # Match within neighbouring buckets, prevent self-matching, and pair pings on the exact same second
    pairs = a.join(
        b,
        on=(
            F.col("a.bucket_lat").between(F.col("b.bucket_lat") - 1,
                                           F.col("b.bucket_lat") + 1)
            & F.col("a.bucket_lon").between(F.col("b.bucket_lon") - 1,
                                              F.col("b.bucket_lon") + 1)
            & (F.col("a.mmsi") < F.col("b.mmsi"))
            & (F.col("a.ts") == F.col("b.ts"))
        ),
        how="inner"
    ).select(
        F.col("a.mmsi").alias("mmsi_a"),
        F.col("b.mmsi").alias("mmsi_b"),
        F.col("a.ts").alias("event_ts"),
        F.col("a.lat").alias("lat_a"),
        F.col("a.lon").alias("lon_a"),
        F.col("b.lat").alias("lat_b"),
        F.col("b.lon").alias("lon_b"),
        F.col("a.ship_name").alias("name_a"),
        F.col("b.ship_name").alias("name_b")
    )
    
    pairs = pairs.withColumn("dist_nm", haversine_expr(F.col("lat_a"), F.col("lon_a"), F.col("lat_b"), F.col("lon_b")))
    
    # Filter candidates strictly to those within the designated collision distance
    pairs = pairs.filter(F.col("dist_nm") <= COLLISION_DIST_NM)
                 
    # Deduplicate collision events between the same pair of ships: keep only their closest point of approach
    w_pair = Window.partitionBy("mmsi_a", "mmsi_b").orderBy(F.col("dist_nm").asc())
    pairs = pairs.withColumn("pair_rn", F.row_number().over(w_pair)).filter(F.col("pair_rn") == 1).drop("pair_rn")

    # Top 500 matches
    best_matches = pairs.orderBy(F.col("dist_nm").asc()).limit(500).toPandas()
    
    if best_matches.empty:
        log.error("No exact-second matches found matching criteria. Stopping.")
        spark.stop()
        return

    collision = best_matches.iloc[0]
    log.info(f"TOP COLLISION FOUND at {collision['event_ts']}! Vessels: {collision['mmsi_a']} & {collision['mmsi_b']}.")
    
    log.info("Top 10 Collision Candidates:")
    for idx, row in best_matches.iterrows():
        log.info(f" #{idx+1}: {row['event_ts']} - {row['mmsi_a']} & {row['mmsi_b']} - Dist: {row['dist_nm']:.4f} NM")

    # ==============================================================================
    # PHASE 4: TRAJECTORY EXTRACTION & REPORTING
    # ==============================================================================
    log.info("Phase 4: Extracting temporal window and rendering visualization...")
    
    event_ts = pd.Timestamp(collision["event_ts"])
    start_ts = event_ts - timedelta(minutes=10)
    end_ts   = event_ts + timedelta(minutes=10)
    
    tracks_df = df_cached.filter(
        (F.col("mmsi").isin(int(collision["mmsi_a"]), int(collision["mmsi_b"]))) & 
        (F.col("ts").between(start_ts, end_ts))
    ).orderBy("ts").toPandas()
    
    track_a = tracks_df[tracks_df["mmsi"] == collision["mmsi_a"]]
    track_b = tracks_df[tracks_df["mmsi"] == collision["mmsi_b"]]
    
    center_loc = [(collision["lat_a"] + collision["lat_b"]) / 2, (collision["lon_a"] + collision["lon_b"]) / 2]
    m = folium.Map(location=center_loc, zoom_start=13, tiles="CartoDB dark_matter")
    
    def add_track_to_map(track, color, mmsi, name):
        """
        Helper function to overlay a vessel's trajectory onto a Folium map.
        It draws a polyline representing the path and adds start/end markers.
        """
        if track.empty: return
        coords = list(zip(track["lat"], track["lon"]))
        folium.PolyLine(coords, color=color, weight=4, opacity=0.8).add_to(m)
        folium.CircleMarker(coords[0], radius=5, color=color, fill=True, tooltip=f"Start: {name}").add_to(m)
        folium.CircleMarker(coords[-1], radius=5, color=color, fill=True, tooltip=f"End: {name}").add_to(m)
        
    add_track_to_map(track_a, "#00cfff", collision["mmsi_a"], collision["name_a"] or "Vessel A")
    add_track_to_map(track_b, "#ff6b6b", collision["mmsi_b"], collision["name_b"] or "Vessel B")
    
    folium.Marker(
        [collision["lat_a"], collision["lon_a"]],
        icon=folium.Icon(color="red", icon="exclamation-sign"),
        tooltip=f"Collision Point (Dist: {collision['dist_nm']:.4f} NM)"
    ).add_to(m)
    
    map_path = os.path.join(OUTPUT_DIR, "collision_map.html")
    m.save(map_path)
    log.info(f"Visual map generated: {map_path}")
    
    # --- Matplotlib Plot ---
    plt.figure(figsize=(10, 8))
    if not track_a.empty:
        plt.plot(track_a["lon"], track_a["lat"], label=f"Vessel A: {collision['name_a'] or collision['mmsi_a']}", color="blue", linewidth=2, marker='o', markersize=3)
        plt.plot(track_a["lon"].iloc[0], track_a["lat"].iloc[0], marker='s', color="blue", markersize=6, label="Start A")
        
    if not track_b.empty:
        plt.plot(track_b["lon"], track_b["lat"], label=f"Vessel B: {collision['name_b'] or collision['mmsi_b']}", color="red", linewidth=2, marker='o', markersize=3)
        plt.plot(track_b["lon"].iloc[0], track_b["lat"].iloc[0], marker='s', color="red", markersize=6, label="Start B")
        
    plt.plot((collision["lon_a"] + collision["lon_b"]) / 2, (collision["lat_a"] + collision["lat_b"]) / 2, 
             marker='*', color="yellow", markersize=15, markeredgecolor="black", label="Collision Point")
    
    plt.title(f"Collision Trajectories around {collision['event_ts']}")
    plt.xlabel("Longitude")
    plt.ylabel("Latitude")
    plt.legend()
    plt.grid(True, linestyle="--", alpha=0.6)
    
    png_path = os.path.join(OUTPUT_DIR, "collision_map.png")
    plt.savefig(png_path, dpi=300, bbox_inches="tight")
    plt.close()
    log.info(f"Matplotlib map generated: {png_path}")
    
    summary_path = os.path.join(OUTPUT_DIR, "results.txt")
    with open(summary_path, "w") as f:
        f.write("TOP 1 AIS COLLISION CANDIDATE\n==============================\n\n")
        for idx, row in best_matches.head(1).iterrows():
            f.write(f"--- Rank #{idx+1} ---\n")
            f.write(f"Time  : {row['event_ts']}\n")
            f.write(f"Dist  : {row['dist_nm']:.4f} NM\n")
            f.write(f"Ship A: MMSI {row['mmsi_a']} ({row['name_a'] or 'Unknown'})\n")
            f.write(f"Ship B: MMSI {row['mmsi_b']} ({row['name_b'] or 'Unknown'})\n")
            f.write(f"Loc A : Lat {row['lat_a']}, Lon {row['lon_a']}\n")
            f.write(f"Loc B : Lat {row['lat_b']}, Lon {row['lon_b']}\n\n")
        
    spark.stop()

if __name__ == "__main__":
    main()
