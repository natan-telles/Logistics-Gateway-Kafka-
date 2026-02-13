from confluent_kafka import Consumer, KafkaError
import json

config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'logistics-monitoring-group', # Our Consumer Group
    'auto.offset.reset': 'earliest'            # Start from the beginning if no offset exists
}

c = Consumer(config)
c.subscribe(['telemetry.raw'])

try:
    while True:
        msg = c.poll(1.0) # Wait for a message for 1 second

        if msg is None: continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        try:
            raw_data = msg.value().decode('utf-8')
            data = json.loads(raw_data)
            truck_id = data['truck_id']
            speed = data['speed']
            if speed > 100:
                print(f"🚨 ALERT: Truck {truck_id} is speeding at {speed} km/h! [Part: {msg.partition()}]")
            else:
                print(f"✅ Truck {truck_id}: {speed} km/h (OK)")
        except json.JSONDecodeError:
            print(f"💀 POISON PILL: Received non-JSON data on Partition {msg.partition()}. Skipping...")
        except KeyError as e:
            print(f"⚠️ SCHEMA ERROR: Missing field {e} in message. Skipping...")

except KeyboardInterrupt:
    c.close()