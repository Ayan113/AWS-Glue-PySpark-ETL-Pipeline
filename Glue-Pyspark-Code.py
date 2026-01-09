"""
AWS Glue PySpark ETL Pipeline
=============================
A production-ready ETL job for partitioning and transforming data files on S3.
Outputs optimized Parquet files with intelligent year/month partitioning.

Author: Ayan Chatterjee
Created: 2024
"""

import sys
import logging
from typing import Optional

import boto3
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_date, split, year, month, dayofmonth

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ============================================================================
# CONFIGURATION
# ============================================================================

CONFIG = {
    "database": "database-name",        # Glue Data Catalog database
    "table_name": "table-name",         # Source table name
    "output_path": "s3://bucket-name/", # S3 output destination
    "partition_keys": ["year", "month"], # Partition columns
    "output_format": "parquet",          # Output file format
}


def initialize_glue_context() -> tuple:
    """
    Initialize Spark and Glue contexts for the ETL job.
    
    Returns:
        Tuple of (SparkContext, GlueContext, Job, args)
    """
    args = getResolvedOptions(sys.argv, ['JOB_NAME'])
    sc = SparkContext()
    glue_context = GlueContext(sc)
    job = Job(glue_context)
    job.init(args['JOB_NAME'], args)
    
    logger.info(f"Initialized Glue job: {args['JOB_NAME']}")
    return sc, glue_context, job, args


def load_source_data(glue_context: GlueContext) -> DynamicFrame:
    """
    Load source data from Glue Data Catalog.
    
    Args:
        glue_context: The Glue context for data operations
        
    Returns:
        DynamicFrame containing the source data
    """
    logger.info(f"Loading data from {CONFIG['database']}.{CONFIG['table_name']}")
    
    dynamic_frame = glue_context.create_dynamic_frame.from_catalog(
        database=CONFIG['database'],
        table_name=CONFIG['table_name'],
        transformation_ctx="source_data"
    )
    
    record_count = dynamic_frame.count()
    logger.info(f"Loaded {record_count} records from source")
    
    return dynamic_frame


def transform_dataframe(df: DataFrame) -> DataFrame:
    """
    Apply transformations to prepare data for partitioned storage.
    
    Transformations:
        - Parse date strings to date type
        - Extract year, month, day components
        - Sort by date for optimal file organization
    
    Args:
        df: Input Spark DataFrame
        
    Returns:
        Transformed DataFrame with partition columns
    """
    logger.info("Applying date transformations...")
    
    transformed_df = (
        df
        .withColumn("date_parsed", to_date(split(df["date"], " ").getItem(0), 'MM/dd/yyyy'))
        .withColumn("year", year(col("date_parsed")))
        .withColumn("month", month(col("date_parsed")))
        .withColumn("day", dayofmonth(col("date_parsed")))
        .orderBy("date_parsed")
    )
    
    logger.info("Date transformations completed successfully")
    return transformed_df


def repartition_data(df: DataFrame, partition_column: str = "day") -> DataFrame:
    """
    Repartition DataFrame for optimized file output.
    
    Args:
        df: Input DataFrame
        partition_column: Column to use for repartitioning
        
    Returns:
        Repartitioned DataFrame
    """
    logger.info(f"Repartitioning data by '{partition_column}'...")
    partitioned_df = df.repartition(partition_column)
    
    num_partitions = partitioned_df.rdd.getNumPartitions()
    logger.info(f"Data repartitioned into {num_partitions} partitions")
    
    return partitioned_df


def save_to_s3(glue_context: GlueContext, df: DataFrame) -> None:
    """
    Convert DataFrame to DynamicFrame and save to S3 as partitioned Parquet.
    
    Args:
        glue_context: Glue context for write operations
        df: DataFrame to save
    """
    logger.info(f"Writing data to {CONFIG['output_path']}...")
    
    # Convert back to DynamicFrame for Glue-optimized writes
    dynamic_frame = DynamicFrame.fromDF(
        df, 
        glue_context, 
        "output_frame",
        transformation_ctx="output_transform"
    )
    
    # Write partitioned Parquet files to S3
    glue_context.write_dynamic_frame.from_options(
        frame=dynamic_frame,
        connection_type="s3",
        connection_options={
            "path": CONFIG['output_path'],
            "partitionKeys": CONFIG['partition_keys']
        },
        format=CONFIG['output_format'],
        transformation_ctx="s3_output"
    )
    
    logger.info("Data successfully written to S3")


def main():
    """
    Main ETL pipeline execution.
    """
    logger.info("=" * 60)
    logger.info("Starting AWS Glue ETL Pipeline")
    logger.info("=" * 60)
    
    try:
        # Initialize Glue context and job
        sc, glue_context, job, args = initialize_glue_context()
        
        # Load source data from Data Catalog
        source_dynamic_frame = load_source_data(glue_context)
        
        # Convert to DataFrame for transformations
        df = source_dynamic_frame.toDF()
        df.show(10, truncate=False)
        
        # Apply transformations
        transformed_df = transform_dataframe(df)
        
        # Repartition for optimal file sizes
        partitioned_df = repartition_data(transformed_df)
        
        # Write to S3
        save_to_s3(glue_context, partitioned_df)
        
        # Commit job bookmark
        job.commit()
        
        logger.info("=" * 60)
        logger.info("ETL Pipeline completed successfully!")
        logger.info("=" * 60)
        
    except Exception as e:
        logger.error(f"ETL Pipeline failed: {str(e)}")
        raise


if __name__ == "__main__":
    main()
