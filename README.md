# In-Database Time Series Clustering on Apache IoTDB

This project reproduces the in-database K-Shape and Medoid-Shape algorithms from the SIGMOD 2025 paper **In-Database Time Series Clustering** on Apache IoTDB 0.13.3. It extends both algorithms to support chunk-level clustering and combines page-level and chunk-level metadata to accelerate queries. In our experiments, these extensions reduced query times on large time series while maintaining clustering accuracy.

## Quick start

### Requirements

- Java 8 or later
- Maven 3.6 or later
- Windows, Linux, or macOS

### Build IoTDB

Run Maven from the repository root. This example assumes the source directory is named `iotdb-0.13.3`.

```bash
cd iotdb-0.13.3
mvn clean package -pl distribution -am -DskipTests
```

The build produces the binary distribution at `distribution/target/apache-iotdb-0.13.3-all-bin.zip`.

### Configure clustering

Extract the ZIP archive. For the Air dataset, append the following settings to `conf/iotdb-engine.properties` in the extracted directory.

```properties
cluster_num=3
seq_length=166
```

### Start the server

Run the command for your operating system from the extracted directory.

```bash
# Windows
sbin\start-server.bat

# Linux / macOS
bash sbin/start-server.sh
```

### Start the command-line client

Open a second terminal in the same directory.

```bash
# Windows
sbin\start-cli.bat -h 127.0.0.1

# Linux / macOS
bash sbin/start-cli.sh -h 127.0.0.1
```

### Import data

Download the `ChlorineConcentration` dataset, referred to here as UCR-Air, from the [UCR Time Series Classification Archive](https://www.cs.ucr.edu/~eamonn/time_series_data_2018/).

The following Windows example imports a CSV file. Replace `path/to/air.csv` with the path to your file.

```bash
cd tools
.\import-csv.bat -h 127.0.0.1 -p 6667 -u root -pw root -f "path/to/air.csv"
```

### Run clustering queries

```sql
-- Page-level K-Shape
SELECT lsmKShape(s0) FROM root.air.d0;

-- Chunk-level K-Shape
SELECT lsmKShape(s0,"level"="chunk") FROM root.air.d0;

-- Page-level Medoid-Shape
SELECT lsmMShape(s0) FROM root.air.d0;

-- Chunk-level Medoid-Shape
SELECT lsmMShape(s0,"level"="chunk") FROM root.air.d0;

-- Time-range query on the ECG dataset
SELECT lsmKShape(s0,"level"="chunk") FROM root.ecg.d0 WHERE time >= 0 AND time <= 233333;
```

## Main contributions

### Reproduction of the original algorithms

We reproduced the in-database K-Shape and Medoid-Shape algorithms on Apache IoTDB 0.13.3 and fixed compilation and runtime issues that arose when adapting the original implementation to this version of IoTDB.

### Chunk-level clustering

- Implemented metadata generation and retrieval at the chunk level.
- Derived exact metadata for each chunk from the precomputed metadata of its pages.
- Combined metadata from both levels to reduce the number of merges during query execution.
- Reduced the number of query-time merges from 93 to 8 on the Air dataset.

### Implementation fixes

- Preserved metadata flags during serialization.
- Fixed a shallow-copy bug that allowed changes to propagate to cached data.
- Fixed compatibility issues with files containing a single chunk.

## Dataset

The experiments use the Air dataset (`ChlorineConcentration`) from the UCR Time Series Classification Archive.

| Property | Value |
| --- | --- |
| Number of subsequences | 4,307 |
| Subsequence length | 166 |
| Number of classes | 3 |
| Data source | Air quality sensors |

## Citation

If you use this work in your research, please cite the original paper.

Yunxiang Su, Kenny Ye Liang, and Shaoxu Song. 2025. In-Database Time Series Clustering. *Proc. ACM Manag. Data* 3, 1 (SIGMOD), Article 46 (February 2025), 26 pages. https://doi.org/10.1145/3709696

## License

This project is released under the Apache License 2.0. The Apache Software Foundation holds the copyright to the original IoTDB source code.
