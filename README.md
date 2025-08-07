# Spotify Real-time Dataflow

This project provides a comprehensive, end-to-end solution for streaming and processing Spotify music data in real time using Apache Kafka and Azure cloud services, and visualizes insights through an interactive Power BI dashboard.

## Architecture Overview

```
Spotify API → Apache Kafka → Azure Data Lake Storage → Azure Data Factory → Azure Synapse Analytics → Azure SQL Database → Power BI
```

This pipeline demonstrates modern data engineering practices including real-time streaming, cloud-native data processing, event-driven automation, and business intelligence visualization.

## Tech Stack

- **Streaming**: Apache Kafka, Python
- **Cloud Storage**: Azure Data Lake Storage Gen2 (ADLS)
- **Data Processing**: Azure Synapse Analytics, Scala/Spark
- **Database**: Azure SQL Database (Serverless)
- **Orchestration**: Azure Data Factory (ADF)
- **Visualization**: Power BI
- **Authentication**: Spotify API, Microsoft Entra ID

## Features

- **Real-time Data Streaming**: Continuously streams Spotify listening history
- **Duplicate Prevention**: Smart deduplication using track ID and timestamp hashing
- **Event-driven Processing**: Automatic data processing triggered by new file arrivals
- **Scalable Architecture**: Serverless and auto-scaling components for cost optimization
- **Comprehensive ETL**: Data cleaning, transformation, and enrichment
- **Interactive Dashboard**: Real-time visualizations of listening patterns and trends

## Project Setup

### Prerequisites

- Azure subscription
- Spotify Developer Account
- Python 3.7+
- Apache Kafka
- Power BI Pro/Premium license

### 1. Kafka Environment Setup

#### Download and Extract Kafka
```bash
wget https://downloads.apache.org/kafka/<VERSION>/kafka_<SCALA_VERSION>-<KAFKA_VERSION>.tgz
tar -xzf kafka_<SCALA_VERSION>-<KAFKA_VERSION>.tgz
```

#### Start Kafka Services
```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka Broker
bin/kafka-server-start.sh config/server.properties

# Create Topic
bin/kafka-topics.sh --create --topic <your_topic_name> --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 2. Spotify API Configuration

#### Create Spotify App
1. Go to [Spotify Developer Dashboard](https://developer.spotify.com)
2. Create new app with required scopes:
   - `user-read-recently-played`
   - `user-read-currently-playing` (optional)
   - `user-read-playback-state`    (optional)
3. Set a redirect URI — this can be any valid URI format (e.g., http://localhost:8888/callback or https://yourapp.com/callback) as long as it matches in both the Spotify dashboard and your code.
4. Note down Client ID and Client Secret

#### Get Refresh Token
Use OAuth flow to obtain refresh token for seamless authentication:

```python
# get_token.py snippet
from spotipy.oauth2 import SpotifyOAuth

sp_oauth = SpotifyOAuth(
    client_id='YOUR_CLIENT_ID',
    client_secret='YOUR_CLIENT_SECRET',
    redirect_uri='YOUR_REDIRECT_URI',
    scope='user-read-recently-played user-read-currently-playing user-read-playback-state'
)
# Follow OAuth process to get refresh token
```

#### Install Dependencies
```bash
pip3 install spotipy kafka-python requests azure-storage-blob
```

### 3. Azure SQL Table Definition

#### Database Schema
```sql
CREATE TABLE <your_table_name> (
    track_name NVARCHAR(200),
    artist_name NVARCHAR(200),
    album_name NVARCHAR(200),
    duration_min FLOAT,
    explicit BIT,
    popularity INT,
    played_at_ts DATETIME,
    fetched_at_ts DATETIME,
    event_id NVARCHAR(100) PRIMARY KEY
);
```

### 4. Security & Permissions Setup

#### Resource Provider Registration
Register Microsoft.EventGrid for storage event triggers:

**Option 1: Azure Portal**
1. Navigate to **Subscriptions** → Your subscription
2. Go to **Resource Providers** in left panel
3. Search for `Microsoft.EventGrid`
4. Select and click **Register**

**Option 2: Azure CLI**
```bash
az provider register --namespace Microsoft.EventGrid
```

#### IAM Role Assignments

**Critical Prerequisites**: Configure these permissions before setting up ADF pipelines.

**A. Synapse Workspace → ADLS Access**
```bash
# Via Azure Portal:
# Storage Account → Access Control (IAM) → Add Role Assignment
# Role: Storage Blob Data Contributor
# Assign to: Managed Identity → Synapse Workspace
```

**B. Azure Data Factory → ADLS Access**
```bash
# Get ADF Managed Identity ID
az datafactory show --name <ADF_NAME> --resource-group <RESOURCE_GROUP> --query identity.principalId

# Assign Contributor role for Event Grid setup
az role assignment create \
  --assignee <ADF_MANAGED_IDENTITY_ID> \
  --role "Contributor" \
  --scope /subscriptions/<SUBSCRIPTION_ID>/resourceGroups/<RESOURCE_GROUP>/providers/Microsoft.Storage/storageAccounts/<STORAGE_ACCOUNT>

# Assign Storage Blob Data Contributor for data access
az role assignment create \
  --assignee <ADF_MANAGED_IDENTITY_ID> \
  --role "Storage Blob Data Contributor" \
  --scope /subscriptions/<SUBSCRIPTION_ID>/resourceGroups/<RESOURCE_GROUP>/providers/Microsoft.Storage/storageAccounts/<STORAGE_ACCOUNT>
```

**Security Best Practices:**
- Use managed identities (no stored credentials)
- Apply principle of least privilege
- Regular access reviews and monitoring

## Implementation Overview

### Kafka Producer (`spotify_to_kafka.py`)
Key features implemented:
- **Token Management**: Automatic refresh token handling
- **Duplicate Prevention**: Track ID-based deduplication with 24-hour cleanup
- **Error Handling**: Robust exception handling for API failures
- **Configurable Polling**: 10-second intervals with batch processing

```python
# Core streaming logic
def stream():
    access_token = get_access_token()
    sp = spotipy.Spotify(auth=access_token)
    
    results = sp.current_user_recently_played(limit=RECENT_LIMIT)
    
    for item in results.get('items', []):
        if track['id'] not in seen_ids:
            data = extract_track_data(item)
            producer.send(TOPIC_NAME, value=data)
            seen_ids.add(track['id'])
```

### Kafka Consumer (`kafka_to_azure.py`)
Streams data from Kafka to Azure Data Lake:
- **File Naming**: Timestamp + UUID for uniqueness
- **Directory Management**: Auto-creates directories
- **Real-time Processing**: Immediate ADLS upload upon message receipt

```python
# Consumer logic
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[KAFKA_BROKER],
    auto_offset_reset='latest',
    group_id='spotify_consumer_group'
)

for message in consumer:
    filename = f"{timestamp}_{uuid}.json"
    upload_to_adls(service_client, data, filename)
```

### Synapse Scala Notebook (`ProcessSpotifyData`)
Data transformation pipeline:
- **Data Reading**: Reads JSON files from ADLS raw folder
- **Transformations**: Duration conversion, timestamp parsing, hash generation
- **Deduplication**: Prevents duplicate inserts using LEFT ANTI JOIN
- **SQL Integration**: Direct JDBC connection to Azure SQL

```scala
// Key transformation logic
val enrichedDF = rawDF
  .withColumn("duration_min", round(col("duration_ms") / 60000.0, 2))
  .withColumn("played_at_ts", to_timestamp(col("played_at")))
  .withColumn("event_id", sha2(concat_ws("||", col("track_id"), col("played_at")), 256))

// Prevent duplicates
val newDF = finalDF.join(existingDF, Seq("event_id"), "left_anti")
newDF.write.mode("append").jdbc(jdbcUrl, "spotify_stream", connectionProperties)
```
## Azure Data Factory Pipeline

### Components
- **Linked Service**: Connects Azure Data Factory to Synapse Analytics using managed identity authentication
- **Pipeline**: Executes a Synapse Notebook that processes newly arrived data
- **Event Trigger**: Automatically runs the pipeline when a new file arrives in a specific folder in Azure Data Lake Storage

### Automation Flow
1. New JSON file uploaded to ADLS
2. Event Grid triggers ADF pipeline
3. Pipeline executes Synapse notebook
4. Data processed and loaded to SQL database

## Power BI Dashboard

### Setup Process
1. **Authentication**: Created Microsoft Entra ID organizational account
2. **Data Source**: Connected to Azure SQL Database
3. **Visualizations**: Real-time listening patterns and analytics
4. **Scheduling**: Automated refresh for latest data

### Key Metrics Displayed
- Track popularity trends
- Artist and album analytics
- Listening duration insights
- Temporal listening patterns

## Running the Pipeline

### Execution Steps
```bash
# Start local Kafka services
bin/zookeeper-server-start.sh config/zookeeper.properties
bin/kafka-server-start.sh config/server.properties

# Run data pipeline
python spotify_to_kafka.py    # Terminal 1
python kafka_to_azure.py      # Terminal 2
```
### Monitoring Points
1. **Kafka**: Message throughput and topic health
2. **ADLS**: File creation in raw folder
3. **ADF**: Pipeline execution status
4. **Synapse**: Notebook run logs
5. **SQL**: Data insertion verification
6. **Power BI**: Dashboard refresh status

## Key Technical Achievements

### Performance Optimizations
- **Serverless Architecture**: Auto-scaling and pay-per-use pricing
- **Batch Processing**: Efficient handling of multiple tracks per API call
- **Smart Caching**: 24-hour deduplication window with automatic cleanup
- **Event-Driven**: Only processes new data, reducing computational overhead

### Data Engineering Best Practices
- **Schema Evolution**: Flexible JSON processing with structured output
- **Error Resilience**: Comprehensive exception handling throughout pipeline
- **Idempotency**: Duplicate prevention ensures data consistency
- **Monitoring**: Built-in logging and status tracking

## Cost Optimization Strategy

### Azure Services Pricing
- **SQL Database**: Serverless tier with auto-pause (1 hour)
- **Synapse**: Small Spark pool with 5-minute auto-pause
- **ADLS**: LRS redundancy for development workloads
- **ADF**: Pay-per-execution model

## Security Implementation

- **Role-Based Access**: Least privilege principle
- **Network Security**: Azure service integration within VNet
- **Token Management**: Secure OAuth refresh token handling

## Repository Structure

```
Spotify Real-time Dataflow/
├── README.md
├── src/
    ├── kafka/
    │   ├── spotify_to_kafka.py
    │   ├── kafka_to_azure.py
    │   └── get_token.py
    ├── synapse/
    │   └── ProcessSpotifyData.ipynb
    └── powerbi/
        └── Spotify_Streams_Dashboard.pbit
```

## Future Enhancements

- **Machine Learning**: Music recommendation algorithms using Azure ML
- **Stream Analytics**: Real-time processing with Azure Stream Analytics
- **Multi-user Support**: Extended pipeline for multiple Spotify accounts
- **Advanced Visualizations**: Interactive Power BI reports with drill-down capabilities
- **Data Quality**: Automated data validation and quality monitoring

## Project Highlights

This project demonstrates:
- **End-to-end Data Engineering**: Complete pipeline from ingestion to visualization
- **Cloud-Native Architecture**: Leveraging Azure's managed services ecosystem
- **Real-time Processing**: Sub-minute latency from API to dashboard
- **Scalable Design**: Auto-scaling components for variable workloads
- **Cost Efficiency**: Serverless and consumption-based pricing models
- **Production-Ready**: Comprehensive error handling and monitoring

---

**Built with care using modern data engineering practices**

*This pipeline showcases the integration of streaming technologies, cloud platforms, and business intelligence tools to create actionable insights from real-time data.*
