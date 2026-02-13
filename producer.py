import json
import time
import random
from confluent_kafka import Producer

# Configuration: point to the broker we started in Docker
config = {'bootstrap.servers': 'localhost:9092'}
p = Producer(config)

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [Partition: {msg.partition()}]")

trucks = ["T-1", "T-2", "T-3"]

try:
    while True:
        for truck_id in trucks:
            payload = {
                "truck_id": truck_id,
                "speed": random.randint(60, 120),
                "status": "moving"
            }
            
            # KEYED MESSAGING: Passing truck_id as the 'key'
            # This ensures all messages for T-1 go to the same partition.
            p.produce(
                'telemetry.raw', 
                key=truck_id, 
                value=json.dumps(payload), 
                #value="ERROR_NOT_JSON_DATA"
                callback=delivery_report
            )
        
        p.flush() # Send everything in the buffer
        time.sleep(2)
except KeyboardInterrupt:
    pass