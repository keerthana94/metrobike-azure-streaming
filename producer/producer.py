import json
import time
import requests

from azure.eventhub import EventHubProducerClient, EventData
from config import EVENT_HUB_CONNECTION_STRING, EVENT_HUB_NAME

URL = "https://gbfs.citibikenyc.com/gbfs/en/station_status.json"

# Create Event Hub producer
producer = EventHubProducerClient.from_connection_string(
    conn_str=EVENT_HUB_CONNECTION_STRING,
    eventhub_name=EVENT_HUB_NAME
)

print("Starting MetroBike Producer...\n")

try:
    while True:
        try:
            # Fetch latest station data
            response = requests.get(URL)
            response.raise_for_status()

            data = response.json()
            stations = data["data"]["stations"]

            sent_count = 0
            batch = producer.create_batch()

            for station in stations:
                event = EventData(json.dumps(station))

                try:
                    batch.add(event)

                except ValueError:
                    # Batch is full, send it
                    producer.send_batch(batch)

                    # Create a new batch
                    batch = producer.create_batch()

                    # Add current event to new batch
                    batch.add(event)

                sent_count += 1

            # Send remaining events
            if len(batch) > 0:
                producer.send_batch(batch)

            print(f"Successfully sent {sent_count} station events.")

        except requests.exceptions.RequestException as e:
            print(f"API Error: {e}")

        except Exception as e:
            print(f"Unexpected Error: {e}")

        print("Waiting 30 seconds...\n")
        time.sleep(30)

except KeyboardInterrupt:
    print("\nProducer stopped by user.")

finally:
    producer.close()
