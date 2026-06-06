# Big Data AIS Collision Detection

This project processes raw Danish Automatic Identification System (AIS) data to identify a real-world vessel collision that happened in December 2021 within a 50 nautical mile radius of `55.225000, 14.245000`.

## Features
- **Apache Spark (PySpark):** Utilized for scalable Big Data processing.
- **Spatio-temporal Binning:** Drastically reduces the computational load (bypassing a full Cartesian product) by clustering records geographically and temporally before joining.
- **Data Quality Validation:** Filters out unparseable timestamps, Null Island coordinates, common invalid MMSIs, base stations, and stationary objects. 
- **GPS Noise Reduction:** Utilizes PySpark native Window functions to calculate point-to-point speeds and exclude non-physical speed jumps.
- **Visualization:** Generates an interactive HTML map illustrating the trajectories surrounding the collision point exactly 10 minutes prior and post-collision.

## Prerequisites
- Docker & Docker Compose (Recommended)
- Alternatively, Python 3.9+ and Java 17 for local native execution.
- The raw CSV datasets from `aisdata.ais.dk` for December 2021.

## How to Run

### Option A: Using Docker (Recommended)

1. **Data Setup**: Ensure all downloaded CSV items (e.g., `aisdk-2021-12-01.csv` through `aisdk-2021-12-31.csv`) are placed inside the `./aisdk-2021-12/` directory at the root of this project.

2. **Build and Execute Application**:
   Utilize `docker-compose` to orchestrate the PySpark Debian environment and heavily mount the correct paths automatically.
   ```bash
   docker-compose build
   docker-compose up
   ```

### Option B: Local Python Execution

1. **Install Dependencies**:
   Make sure `JAVA_HOME` is set properly to your Java 17 installation. Then install the project dependencies (defined in `pyproject.toml`):
   ```bash
   pip install .
   ```

2. **Run the Script**:
   Execute the processing script directly via your local Python environment:
   ```bash
   python vessels_collision_detection.py
   ```

## Outputs

After the script is finished running, navigate to the newly generated `./output/` directory. You will find:
- `collision_map.html`: An interactive geospatial trajectory visualization (can be opened in any web browser).
- `collision_map.png`: A static Matplotlib visual plot of the collision.
- `results.txt`: A summary report stating exactly which vessels converged, the closest point of approach in nautical miles, and exact coordinate metadata.