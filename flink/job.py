import os
from pyflink.common import WatermarkStrategy, Time
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.table import (StreamTableEnvironment, DataTypes, Schema, 
                           TableDescriptor, FormatDescriptor)
from pyflink.table.expressions import col, lit, call
from pyflink.table.window import Tumble, Slide

def run_flink_job():
    kafka_bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    # 1. Setup Environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)
    
    t_env = StreamTableEnvironment.create(env)
    
    # Download and add Kafka connector JAR
    # In a production Dockerfile, we'd pre-download this. 
    # For now, we assume it's available in the Flink lib or added via configuration.
    kafka_jar = "file:///opt/flink/lib/flink-sql-connector-kafka-1.17.1.jar"
    t_env.get_config().set("pipeline.jars", kafka_jar)

    # 2. Define Source: User Events
    t_env.execute_sql(f"""
        CREATE TABLE user_events (
            user_id STRING,
            content_id STRING,
            event_type STRING,
            `timestamp` TIMESTAMP(3),
            is_late BOOLEAN,
            WATERMARK FOR `timestamp` AS `timestamp` - INTERVAL '30' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'user-events',
            'properties.bootstrap.servers' = '{kafka_bootstrap_servers}',
            'properties.group.id' = 'flink-feature-eng',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """)

    # 3. Define Source: Content Metadata (Compacted)
    t_env.execute_sql(f"""
        CREATE TABLE content_metadata (
            id STRING,
            category STRING,
            creator STRING,
            PRIMARY KEY (id) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'content-metadata',
            'properties.bootstrap.servers' = '{kafka_bootstrap_servers}',
            'key.format' = 'raw',
            'value.format' = 'json'
        )
    """)

    # 4. Define Sink: Feature Store (Compacted)
    t_env.execute_sql(f"""
        CREATE TABLE feature_store (
            entity_id STRING,
            feature_name STRING,
            feature_value DOUBLE,
            computed_at TIMESTAMP(3),
            PRIMARY KEY (entity_id, feature_name) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'feature-store',
            'properties.bootstrap.servers' = '{kafka_bootstrap_servers}',
            'key.format' = 'json',
            'value.format' = 'json'
        )
    """)

    # 4b. Define Sink: Pipeline Metrics
    t_env.execute_sql(f"""
        CREATE TABLE pipeline_metrics (
            metric_name STRING,
            metric_value DOUBLE,
            computed_at TIMESTAMP(3),
            PRIMARY KEY (metric_name) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'pipeline-metrics',
            'properties.bootstrap.servers' = '{kafka_bootstrap_servers}',
            'key.format' = 'json',
            'value.format' = 'json'
        )
    """)

    # 5. Compute Features
    # ... (Feature 1 & 2 as before)
    
    t_env.execute_sql("""
        INSERT INTO feature_store
        SELECT user_id, 'user_click_count_1h', CAST(COUNT(*) AS DOUBLE), TUMBLE_END(`timestamp`, INTERVAL '1' HOUR)
        FROM user_events GROUP BY user_id, TUMBLE(`timestamp`, INTERVAL '1' HOUR)
    """)

    t_env.execute_sql("""
        INSERT INTO feature_store
        SELECT content_id, 'content_view_velocity_15m', CAST(COUNT(*) AS DOUBLE), HOP_END(`timestamp`, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)
        FROM user_events GROUP BY content_id, HOP(`timestamp`, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)
    """)

    # Feature 3: Category Affinity (Temporal Join)
    t_env.execute_sql("""
        INSERT INTO feature_store
        SELECT 
            CONCAT(u.user_id, ':', m.category) as entity_id,
            'user_category_affinity_2h' as feature_name,
            CAST(COUNT(*) AS DOUBLE) as feature_value,
            TUMBLE_END(u.`timestamp`, INTERVAL '2' HOUR) as computed_at
        FROM user_events u
        JOIN content_metadata FOR SYSTEM_TIME AS OF u.`timestamp` m
        ON u.content_id = m.id
        GROUP BY u.user_id, m.category, TUMBLE(u.`timestamp`, INTERVAL '2' HOUR)
    """)

    # 6. Compute Metrics: Late Events Counter
    t_env.execute_sql("""
        INSERT INTO pipeline_metrics
        SELECT 
            'late_events_total' as metric_name,
            CAST(COUNT(*) AS DOUBLE) as metric_value,
            CURRENT_TIMESTAMP as computed_at
        FROM user_events
        WHERE is_late = TRUE
        GROUP BY 'late_events_total'
    """)

if __name__ == '__main__':
    run_flink_job()
