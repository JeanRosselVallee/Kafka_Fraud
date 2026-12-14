
# Real-Time Kafka Fraud Detection Pipeline & Multi-Model Architecture

A real-time financial stream processing system designed to detect fraudulent banking transactions. Built with Python, Apache Kafka, and `scikit-learn`, this project streams transaction data, applies a monetary amount band multi-model prediction engine, and outputs real-time alert and monitoring metrics. The consumer component is containerized with Docker and deployed to Google Cloud Platform (GCP) using Cloud Run Worker Pools.

---

<img src="./doc/infographic_Fraud_Detection.png">

---

## Table of Contents

<div align="center"><b> 🔸
  <a href="#1-system-architecture">Architecture</a> 🔸
  <a href="#2-key-features--contributions">Key Features</a> 🔸
  <a href="#3-machine-learning-strategy">ML Strategy</a> 🔸
  <a href="#4-real-time-consumer--window-monitoring">Monitoring</a> 🔸
  <a href="#5-repository-structure">Repository</a> 🔸
  <a href="#6-deployment--operations">Deployment</a> 🔸
</b></div>

---

## 1. System Architecture

The pipeline consists of three core components connected in a stream processing workflow:

```
+------------------------+      +-------------------------+      +---------------------------------+
| Transaction Producer   | ---> | Apache Kafka Broker     | ---> | Real-Time Consumer & Engine     |
| (Batch 300 msgs)       |      | (Blent Managed Stream)  |      | (Multi-Model ML / Cloud Run)    |
+------------------------+      +-------------------------+      +---------------------------------+
```

1. **Producer (`src/producer.py`)**: Reads raw historical transaction data from batch files and streams payloads to the Kafka topic in configurable batches of **300 transactions**.
2. **Kafka Broker**: Managed event streaming infrastructure provided by the Blent platform (`financial-transactions` topic).
3. **Consumer (`src/consumer.py`)**: Real-time event consumer that ingests streamed transaction payloads, extracts feature vectors, routes transactions to band-specific machine learning models, and computes live operational metrics.

---

## 2. Key Features & Contributions

* **Multi-Model Band Architecture**: Replaces monolithic classification with targeted Logistic Regression models trained on specific transaction amount intervals to minimize misclassification errors.
* **Custom Financial Cost Scorer**: Optimizes decision thresholds and model hyperparameters based on true business risk—penalizing unrecovered missed frauds heavily relative to customer alert investigation costs.
* **Dual-Window Live Monitoring**: Calculates aggregated statistics per **1-second execution cycle** and across a **30-second sliding window**, outputting live performance metrics to the console and structured log files.
* **Serverless Container Deployment**: Packaged into a Docker container and deployed as a **GCP Cloud Run Worker Pool** for background event stream consumption without exposing public HTTP endpoints.

---

## 3. Machine Learning Strategy

### 3.1 Monetary Amount Band Segmentation
To meet strict client error specifications ($\text{False Negatives} \le 10\%$, $\text{False Positives} \le 20\%$), transactions are partitioned into 6 distinct financial amount bands. Each band is evaluated by a dedicated, hyperparameter-tuned `scikit-learn` Logistic Regression model:

| Band Index | Amount Range ($) | Target Fraud Behavior & Model Artifact |
| :---: | :--- | :--- |
| **0** | $[0; 200{,}000>$ | High-volume everyday transfers (`fraud_model_0.joblib`) |
| **1** | $[200{,}000; 500{,}000>$ | Mid-tier commercial payments (`fraud_model_1.joblib`) |
| **2** | $[500{,}000; 1{,}500{,}000>$ | Large corporate transactions (`fraud_model_2.joblib`) |
| **3** | $[1{,}500{,}000; 3{,}000{,}000>$ | High-value account drains (`fraud_model_3.joblib`) |
| **4** | $[3{,}000{,}000; 10{,}000{,}000>$ | Institutional transfer spikes (`fraud_model_4.joblib`) |
| **5** | $[10{,}000{,}000; \infty>$ | Max-cap anomaly events (`fraud_model_5.joblib`) |

### 3.2 Custom Business Cost Metric ($K = 1{,}546$)

Rather than evaluating models on symmetric accuracy, model selection and grid-search cross-validation use a **custom financial loss function**:

$$
\text{Total Cost} = (FN \times \text{Cost}_{FN}) + (FP \times \text{Cost}_{FP})
$$

The weighting ratio $K$ is derived from the client's error specification and the class imbalance, not from an arbitrary assumption:

$$
K = \frac{\text{Cost}_{FN}}{\text{Cost}_{FP}}
  = 2 \times \frac{N}{P}
  = 2 \times 773
  \approx 1{,}546
$$

* **False Negative ($FN$) Cost**: one missed fraud is reimbursed in full by the bank, with no recovery. It is weighted as $K$ false positives.
* **False Positive ($FP$) Cost**: customer notification and manual case investigation — the reference unit ($1$).
* **Interpretation**: since the client tolerates up to $10\%$ of $P$ in missed frauds and $20\%$ of $N$ in false alerts, the tolerated count ratio is $\frac{0.10\,P}{0.20\,N} = \frac{1}{2N/P}$. Setting $K = 2N/P$ makes one $FN$ weigh exactly as many $FP$ as the specification tolerates, so both constraints saturate at the optimum.

Models are tuned with regularisation strength and class balancing to minimize total financial loss.

---

## 4. Real-Time Consumer & Window Monitoring

As the consumer processes incoming batches from Kafka, it maintains stream state and reports performance metrics at two temporal granularities:

* **1-Second Cycle Metrics**: Measures immediate batch throughput, ingested volume, predicted fraud count, and model inference latency.
* **30-Second Sliding Window**: Computes rolling metrics including transaction velocity, cumulative fraud count, estimated fraud exposure ($\$$), and alert rate.

All metrics are logged to standard output for live telemetry and written to `/logs/consumer_metrics.log` for persistence.

---

## 5. Repository Structure

```
.
├── src/
│   ├── producer.py        # Streams transaction payloads in batches of 300
│   ├── consumer.py        # Real-time Kafka consumer & dual-window aggregator
│   └── model_utils.py     # Feature transformation & amount band inference logic
├── models/                # Pre-trained joblib artifacts (fraud_model_0..5)
├── config/                # Kafka connection & topic parameters
├── docker/
│   └── Dockerfile         # Production runtime environment definition
├── data/                  # Sample raw batch transaction dataset
├── requirements.txt       # Dependencies (kafka-python, scikit-learn, pandas)
└── README.md              # Project documentation
```

---

## 6. Deployment & Operations

### 6.1 Prerequisites & Installation
Ensure Python 3.10+ and Docker are installed locally.

```bash
# Clone repository
git clone [suspicious link removed]
cd Kafka_Fraud

# Create virtual environment & install dependencies
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

```

### 6.2 Local Execution

1. **Start the Consumer**:

```
python3 src/consumer.py

```

1. **Start the Producer** (in a separate terminal):

```
python3 src/producer.py --batch-size 300

```

### 6.3 Docker Containerization

Build and run the consumer container locally:

```bash
# Build Docker image
docker build -t kafka-fraud-consumer:latest -f docker/Dockerfile .

# Run container locally
docker run --rm --name fraud-consumer kafka-fraud-consumer:latest

```

### 6.4 GCP Cloud Run Worker Pool Deployment

The consumer application is deployed as a pull-based **Cloud Run Worker Pool** on Google Cloud Platform:

```bash
# Tag and push image to GCP Artifact Registry
docker tag kafka-fraud-consumer:latest gcr.io/YOUR_PROJECT_ID/kafka-fraud-consumer:latest
docker push gcr.io/YOUR_PROJECT_ID/kafka-fraud-consumer:latest

# Deploy to Cloud Run Worker Pools
gcloud run worker-pools deploy kafka-fraud-consumer \
  --image gcr.io/YOUR_PROJECT_ID/kafka-fraud-consumer:latest \
  --region europe-west1 \
  --instances 1

# Stop execution when idle
gcloud run worker-pools update kafka-fraud-consumer --instances=0
```