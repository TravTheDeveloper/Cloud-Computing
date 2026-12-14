# Real-Time Cloud Weather Streaming Pipeline

An end-to-end, event-driven data streaming pipeline built on AWS that ingests live meteorological telemetry, processes and classifies anomalies in real time, and visualizes updates on a live dashboard.

## Architecture

```text
Open-Meteo API ──► producer.py (Python) ──► Amazon Kinesis Data Streams
                                                     │
                                             (Event Source Mapping)
                                                     ▼
Streamlit Dashboard ◄── Amazon DynamoDB ◄── AWS Lambda (Stream Processor)
```

### AWS Components (`us-east-2`)
* **Ingestion (`Weather-Telemetry-Stream`):** Amazon Kinesis Data Stream partitioned by `city` (`PartitionKey=city`) so records for each city land on the same shard and preserve the order.
* **Stream Processing (`process-weather-stream`):** Python 3.12 AWS Lambda triggered in micro batches (`BatchSize=5`, `StartingPosition=LATEST`) to decode base64 Kinesis payloads and classify weather alerts (`NORMAL`, `ELEVATED`, `WARNING`).
* **Storage (`WeatherTelemetry`):** Amazon DynamoDB table (`city` as Partition Key, `timestamp` as Sort Key) storing enriched telemetry.
* **Visualization (`dashboard.py`):** Auto refreshing Streamlit web app polling DynamoDB every 3 seconds.

---

## How to Run Locally

### 1. Prerequisites
* Python 3.10+
* An AWS account with permissions for Kinesis, Lambda, DynamoDB, and IAM

### 2. AWS Infrastructure Setup (`us-east-2`)
1. **Kinesis Data Stream:** Create a stream named `Weather-Telemetry-Stream` (Provisioned with 1 shard or On-demand).
2. **DynamoDB Table:** Create a table named `WeatherTelemetry` with Partition Key `city` (`String`) and Sort Key `timestamp` (`String`).
3. **IAM Role:** Create a Lambda execution role (`weather-lambda-kinesis-role`) with `AWSLambdaKinesisExecutionRole` and `AmazonDynamoDBFullAccess`.
4. **Lambda Function:** Deploy `lambda_function.py` to a Python 3.12 function named `process-weather-stream` using `weather-lambda-kinesis-role`, then link the Kinesis stream trigger (`BatchSize=5`, `StartingPosition=LATEST`).

### 3. Configure Local Credentials & Install Dependencies
```bash
git clone <your-repo-url>
cd weather-stream-pipeline

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Create `~/.aws/credentials` and `~/.aws/config` with an IAM user that has `AmazonKinesisFullAccess` and `AmazonDynamoDBFullAccess`:
```ini
# ~/.aws/credentials
[default]
aws_access_key_id = YOUR_ACCESS_KEY_ID
aws_secret_access_key = YOUR_SECRET_ACCESS_KEY
```
```ini
# ~/.aws/config
[default]
region = us-east-2
```

### 4. Start the Producer & Live Dashboard
Open two terminals inside `weather-stream-pipeline` (with `.venv` activated):

* **Terminal 1 (Start streaming live weather events):**
  ```bash
  python producer.py
  ```
* **Terminal 2 (Launch the live visualization):**
  ```bash
  streamlit run dashboard.py
  ```
  Open `http://localhost:8501` in your browser.