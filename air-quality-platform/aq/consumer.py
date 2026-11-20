import json
import os
import time
from kafka import KafkaConsumer
from .infra import put_envelope,log,alert

def main():
    while True:
        try:
            consumer=KafkaConsumer('air-quality.raw',bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP','kafka:9092'),
              group_id='bronze-writer-v1',enable_auto_commit=False,auto_offset_reset='earliest',
              max_poll_records=1,value_deserializer=lambda x:json.loads(x))
            for message in consumer:
                # Durable, idempotent Bronze write BEFORE offset acknowledgement.
                key=put_envelope(message.value)
                consumer.commit()
                log('kafka_to_bronze',bronze_key=key,offset=message.offset)
        except Exception as e:
            log('consumer_failed',error_type=type(e).__name__)
            alert('Kafka Bronze consumer retrying after '+type(e).__name__)
            try: consumer.close()
            except Exception: pass
            time.sleep(10)

if __name__=='__main__': main()
