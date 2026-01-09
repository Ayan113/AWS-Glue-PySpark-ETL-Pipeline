# AWS Glue PySpark ETL Pipeline

A production-ready AWS Glue ETL job built with PySpark for efficient data partitioning and transformation. This pipeline ingests raw data from S3, applies transformations, and outputs optimized Parquet files with intelligent partitioning.

## 🚀 Features

- **Dynamic Frame Processing** - Leverages AWS Glue's DynamicFrames for schema flexibility
- **Intelligent Partitioning** - Automatically partitions data by year/month for optimal query performance
- **Parquet Output** - Stores data in columnar Parquet format for 10x compression and faster analytics
- **Date Parsing & Enrichment** - Extracts temporal components for time-series analysis
- **Job Bookmarking** - Tracks processed files to prevent duplicate processing
- **Production-Ready Logging** - Comprehensive logging for monitoring and debugging

## 📋 Prerequisites

- AWS Account with Glue service access
- S3 buckets configured for input/output
- Glue Data Catalog with database and table definitions
- IAM role with appropriate Glue and S3 permissions

## 🛠️ Configuration

Before deploying, update these parameters in `Glue-Pyspark-Code.py`:

| Parameter | Description |
|-----------|-------------|
| `database` | Your Glue Data Catalog database name |
| `table_name` | Source table in the Data Catalog |
| `s3://bucket-name/` | Target S3 path for partitioned output |

## 📁 Data Flow

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│   S3 Raw Data   │ ──▶ │  Glue ETL Job    │ ──▶ │  Partitioned    │
│   (CSV/JSON)    │     │  (This Script)   │     │  Parquet Files  │
└─────────────────┘     └──────────────────┘     └─────────────────┘
                               │
                               ▼
                        ┌──────────────┐
                        │ Glue Catalog │
                        │   Metadata   │
                        └──────────────┘
```

## 🔧 How It Works

1. **Ingestion** - Reads data from Glue Data Catalog (backed by S3)
2. **Transformation** - Converts DynamicFrame to Spark DataFrame for complex operations
3. **Date Processing** - Parses date strings and extracts year, month, day components
4. **Repartitioning** - Redistributes data by partition keys for optimal file sizes
5. **Output** - Writes partitioned Parquet files back to S3
6. **Bookmarking** - Commits job state for incremental processing

## 📊 Output Structure

```
s3://your-bucket/
├── year=2024/
│   ├── month=01/
│   │   ├── part-00000.parquet
│   │   └── part-00001.parquet
│   └── month=02/
│       └── part-00000.parquet
└── year=2023/
    └── month=12/
        └── part-00000.parquet
```

## 🚀 Deployment

1. Upload `Glue-Pyspark-Code.py` to an S3 bucket
2. Create a new Glue Job in the AWS Console
3. Configure the job to use the uploaded script
4. Set up job parameters and IAM role
5. Enable job bookmarking for incremental loads
6. Schedule or trigger the job as needed

## 📈 Performance Tips

- **Partition Pruning** - Query only specific partitions in Athena for faster results
- **File Size** - Target 128MB-1GB files per partition for optimal performance
- **Compression** - Parquet with Snappy compression (default) balances speed and size

## 📝 License

MIT License - Feel free to use and modify for your projects.

---
*Built with AWS Glue, PySpark, and ❤️*
