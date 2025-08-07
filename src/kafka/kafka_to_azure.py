import json
import time
import uuid
from kafka import KafkaConsumer
from azure.storage.filedatalake import DataLakeServiceClient
from datetime import datetime, timezone

# === CONFIG ===
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'YOUR_TOPIC_NAME'

# Azure Storage account info
STORAGE_ACCOUNT_NAME = 'YOUR_STORAGE_ACCOUNT_NAME'
STORAGE_ACCOUNT_KEY = 'YOUR_STORAGE_ACCOUNT_KEY'
FILE_SYSTEM_NAME = 'YOUR_CONTAINER_NAME'
DIRECTORY_NAME = 'YOUR_FOLDER_NAME'  # folder inside container to store files

# === Kafka Consumer Setup ===
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[KAFKA_BROKER],
    auto_offset_reset='latest',  # read only new messages, not old ones
    enable_auto_commit=True,
    group_id='YOUR_CONSUMER_GROUP_NAME',  # provide a meaningful, unique name for the consumer group
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# === Azure DataLake Service Client ===
def get_datalake_service_client():
    account_url = f"https://{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
    return DataLakeServiceClient(account_url=account_url, credential=STORAGE_ACCOUNT_KEY)

def upload_to_adls(service_client, filesystem_name, directory_name, file_name, data):
    file_system_client = service_client.get_file_system_client(filesystem_name)
    
    # Create directory if it doesn't exist
    try:
        directory_client = file_system_client.get_directory_client(directory_name)
        directory_client.get_directory_properties()
    except Exception:
        directory_client = file_system_client.create_directory(directory_name)
    
    file_client = directory_client.create_file(file_name)
    file_client.append_data(data, offset=0, length=len(data))
    file_client.flush_data(len(data))

# === Main consumer loop ===
def consume_and_upload():
    service_client = get_datalake_service_client()
    print("Azure DataLake client initialized. Listening to Kafka topic...")

    for message in consumer:
        data = message.value
        now = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        unique_id = uuid.uuid4().hex[:8]
        filename = f"{now}_{unique_id}.json"

        json_data = json.dumps(data)
        print(f"Uploading file: {filename} with track: {data.get('track_name')}")

        try:
            upload_to_adls(service_client, FILE_SYSTEM_NAME, DIRECTORY_NAME, filename, json_data.encode('utf-8'))
            print(f"Uploaded {filename} successfully.\n")
        except Exception as e:
            print(f"Failed to upload {filename}: {e}")

if __name__ == '__main__':
    consume_and_upload()

