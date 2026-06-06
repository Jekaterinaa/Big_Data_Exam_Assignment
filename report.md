# Big Data AIS Collision Detection - Written Report

## Methodology

### Phase 1: Ingestion, Validation & Temporal Scoping
Raw AIS data often contains errors or incorrect formats. To fix this, the data was cleaned using the following steps:
- **Domain & Timestamp Filtering:** MMSI numbers must have 9 digits (from `100000000` to `999999999`). Coordinates must fall within normal limits (-90 to 90 for Latitude, -180 to 180 for Longitude). Rows with missing timestamps, locations, or MMSI values are removed.
- **Navigational & Trajectory Filtering:** The script keeps only moving vessels by requiring a Speed Over Ground (SOG) between 5.0 and 50.0 knots. It removes vessels with statuses like `At anchor`, `Moored`, `Aground`, or `Not under command`. It also excludes non-commercial or rescue vessels using keywords like `KBV`, `RESCUE`, or `SAR`.

### Phase 2: Spatial Optimization & Kinematic Cleaning
To process data only in the Area of Interest (AOI):
- **Spatial Trimming:** The code limits data to a 50 NM radius around the AOI using a bounding box and a Haversine distance filter.
- **Deduplication & GPS Anomalies:** The code removes duplicate points that have the same time and MMSI. It uses a PySpark Window function to sort pings by time and calculate the distance between them. It removes "ghost pings" where a vessel jumps more than 5.0 Nautical Miles between two points.

### Phase 3: Collision Detection Engine
Calculating the distance between all points takes too much time ($O(n^2)$). Instead, the script uses a Spatio-Temporal join:
- **Bucketing / Grid Snap:** Coordinates are grouped into grid buckets of 0.15 degrees to reduce the number of checks.
- **Synchronous Pings:** The code joins records from the same or neighboring buckets only if they share the exact same timestamp (`a.ts == b.ts`).
- **Distance & CPA Filtering:** The code calculates the distance for pairs of different vessels (`a.mmsi < b.mmsi`). If the distance is under 0.1 NM, it saves the pair. It then keeps only the point where the distance was the smallest (Closest Point of Approach).

### Phase 4: Trajectory Extraction & Reporting
After finding a collision, the script maps the paths of the vessels:
- **Temporal Windowing:** It extracts a 20-minute window (10 minutes before and 10 minutes after the collision) for the target vessels.
- **Visualization:** It uses Folium and Matplotlib to create map visuals and charts showing the vessel paths.

## Conclusion and Findings
The PySpark script successfully filtered the data and identified the collision event based on the 0.1 NM distance limit.

The program found the following collision details:
- **Timestamp:** `2021-12-13 02:27:29`
- **Distance at Closest Point:** `0.0403 NM`
- **Vessel A:** `KARIN HOEJ` (MMSI: `219021240`) at Lat 55.223067, Lon 14.24373
- **Vessel B:** `MV SCOT CARRIER` (MMSI: `232018267`) at Lat 55.223097, Lon 14.244907

The tools generated maps that plot the true trajectories of the two vessels involved in the incident in the Baltic Sea.