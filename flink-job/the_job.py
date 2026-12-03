from dotenv import load_dotenv
import os
import json
import requests
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.table.udf import ScalarFunction, udf
from pyflink.common import WatermarkStrategy, Duration, Time, Types, SimpleStringSchema
from pyflink.datastream.functions import MapFunction
from datetime import timedelta
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.common.serialization import Encoder
import json, datetime
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream.connectors.file_system import (
    FileSink,
    OutputFileConfig,
)

from pathlib import Path

class EventMapper(MapFunction):
    def map(self, raw):
        d = json.loads(raw)
        d['event_timestamp'] = datetime.datetime.fromisoformat(
            d['event_time'].replace('Z', '+00:00'))
        return d

load_dotenv("../.env")
KAFKA_INTERNAL_SERVERS = os.environ["KAFKA_INTERNAL_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
KAFKA_GROUP = os.environ["KAFKA_GROUP"]
KAFKA_SECURITY_PROTOCOL = os.environ["KAFKA_SECURITY_PROTOCOL"]
POSTGRES_URL = os.environ["POSTGRES_URL"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]
IP_GEOLOCATION_URL = os.environ["IP_GEOLOCATION_URL"]

class GetLocation(ScalarFunction):
  def eval(self, ip_address):
    response = requests.get(IP_GEOLOCATION_URL, params={'ip': ip_address})

    if response.status_code != 200:
        # Return empty dict if request failed
        return json.dumps({})

    data = json.loads(response.text)

    # Extract the country and state from the response
    # This might change depending on the actual response structure
    country = data.get('country_code', '')
    region = data.get('region', '')
    city = data.get('city', '')
    return json.dumps({'country': country, 'region': region, 'city': city})
  
# get_location = udf(GetLocation(), result_type=DataTypes.STRING())

class CountProcess(KeyedProcessFunction):
    def __init__(self, timeout_ms: int = 0):
        super().__init__()
        self.timeout_ms = timeout_ms
        self.state_count = None

    def open(self, runtime_context: RuntimeContext):
        descriptor = ValueStateDescriptor("state_count", Types.LONG())
        self.state_count = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        current = self.state_count.value()
        if current is None:
            current = 0
        current += 1
        self.state_count.update(current)
        yield {
            "ip": ctx.get_current_key(),
            "event": value,          # dict; serialized once at the end
            "count": current,
        }

    def on_timer(self, timestamp, ctx):
        key = ctx.get_current_key()
        self.state_count.clear()
        yield f"Session closed for key={key} at {timestamp}"

class FormatWindowResult(ProcessWindowFunction):
    def process(self, key, context, elements):
        # 'elements' contains only the single final count from CountAggregate
        count = next(iter(elements))
        yield (key, context.window().end, count)
        
class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp: int) -> int:
        # `value` here is the dict returned by your EventMapper
        return int(value['event_timestamp'].timestamp() * 1000)

def log_processing():
    # Set up the execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    
    src = KafkaSource.builder() \
        .set_bootstrap_servers(KAFKA_INTERNAL_SERVERS) \
        .set_topics(KAFKA_TOPIC) \
        .set_group_id(KAFKA_GROUP) \
        .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()
    txt_sink = (
        FileSink.for_row_format(
            base_path = "./output_text",
            encoder = Encoder.simple_string_encoder("UTF-8")
        )
        .with_output_file_config(
            OutputFileConfig.builder()
            .with_part_prefix("events")
            .with_part_suffix(".txt")
            .build()
        )
        .build()
    )
    stream = env.from_source(src, WatermarkStrategy.no_watermarks(), "kafka").map(EventMapper())
    stream = stream.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10))
            .with_timestamp_assigner(EventTimestampAssigner())
    )
    print('got streaming environment')
    env.enable_checkpointing(10 * 1000)
    env.set_parallelism(1)
    tech_sessions = (stream
        # .filter(lambda e: e['host'] == 'techcreator.io')
        .key_by(lambda e: e['ip'])
        # .window(TumblingEventTimeWindows.of(Time.minutes(5)))
        # .aggregate(CountAggregate(), window_function=FormatWindowResult()))   # or .process(...)
        .process(CountProcess())) 
    string_stream = tech_sessions.map(
        lambda record: json.dumps(record, default=str),
        output_type=Types.STRING(),
    )
    string_stream.sink_to(txt_sink)
    env.execute("Flink Streaming Job")
    
    
if __name__ == "__main__":
    log_processing()