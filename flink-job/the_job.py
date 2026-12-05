import os
from dotenv import load_dotenv
from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.window import Tumble

load_dotenv("../.env")
KAFKA_INTERNAL_SERVERS = os.environ["KAFKA_INTERNAL_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
KAFKA_GROUP = os.environ["KAFKA_GROUP"]
KAFKA_SECURITY_PROTOCOL = os.environ["KAFKA_SECURITY_PROTOCOL"]
POSTGRES_URL = os.environ["POSTGRES_URL"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]
    

def log_processing_table_api():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().set("table.exec.source.idle-timeout", "30 s")
    pattern = "yyyy-MM-dd''T''HH:mm:ss.SSS''Z''"
    
    # 1. Define Kafka Source
    t_env.execute_sql(f"""
        CREATE TABLE web_events (
            ip STRING,
            url STRING,
            host STRING,
            referer STRING,
            user_agent STRING,
            event_time STRING,
            event_timestamp AS TO_TIMESTAMP(event_time, '{pattern}'),
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '10' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{KAFKA_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_INTERNAL_SERVERS}',
            'properties.group.id' = '{KAFKA_GROUP}',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'ISO-8601'
        )
    """)

    # 2. Define JDBC Sink
    t_env.execute_sql(f"""
        CREATE TABLE postgres_sink (
            host STRING,
            window_start_timestamp TIMESTAMP,
            window_end_timestamp TIMESTAMP,
            event_count BIGINT
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{POSTGRES_URL}',
            'table-name' = 'aggregated_web_events',
            'username' = '{POSTGRES_USER}',
            'password' = '{POSTGRES_PASSWORD}',
            'sink.buffer-flush.max-rows' = '100',
            'sink.buffer-flush.interval' = '200ms'
        )
    """)

    # 3. Execute Query (No custom Python UDFs required!)
    t_env.execute_sql("""
        INSERT INTO postgres_sink
        SELECT 
            host, 
            window_start, 
            window_end, 
            COUNT(*) as event_count
        FROM TABLE(
            TUMBLE(TABLE web_events, DESCRIPTOR(event_timestamp), INTERVAL '1' MINUTE)
        )
        GROUP BY host, window_start, window_end
    """).wait()

if __name__ == "__main__":
    log_processing_table_api()