# AWS Real-Time Order Risk Scoring Pipeline

An end-to-end streaming ML pipeline built on AWS with Terraform, Apache Kafka (KRaft mode) in Docker, Python 3.12, `scikit-learn`, and Amazon S3 — designed to fit inside a single Free-Tier-sized `t3.micro` instance using least-privilege IAM and zero hardcoded AWS credentials.

## Architecture

```mermaid
flowchart LR
    P["app/producer.py<br/>Synthetic Orders"] -->|"JSON (:9092)"| K["Apache Kafka 4.4.0<br/>KRaft · topic: orders"]
    K -->|"manual offset commit"| C["app/consumer.py<br/>LogisticRegression Scorer"]
    C -->|"JSONL batches (IAM Role)"| S["Amazon S3 Data Lake<br/>scored/dt=YYYY-MM-DD/"]
```

- **No SSH port 22 exposed:** Security group is egress-only; host administration runs exclusively through **AWS Systems Manager Session Manager**.
- **No static AWS keys:** `boto3` authenticates via the attached EC2 IAM role (`order-risk-ec2-role`), scoped strictly to `s3:ListBucket` on the lake bucket plus `s3:GetObject` / `s3:PutObject` on `raw/*` and `scored/*`.
- **At-least-once delivery:** `app/consumer.py` runs with `enable.auto.commit=False` and calls synchronous `consumer.commit(asynchronous=False)` only *after* `s3_client.put_object` succeeds.

## Tech Stack

| Layer | Choice |
| :--- | :--- |
| **IaC** | Terraform (`infra/`: VPC, subnet, IGW, egress-only SG, EC2, S3, IAM) |
| **Compute** | AWS EC2 `t3.micro` (`ap-south-1`), Amazon Linux 2023, 20 GB EBS, 2 GB swap |
| **Streaming** | `apache/kafka:4.4.0` (single-node KRaft) via Docker Compose (`docker-compose.yml`) |
| **App Runtime** | Python 3.12 (`.venv`), `confluent-kafka==2.16.2`, `boto3==1.45.8`, `scikit-learn==1.10.0`, `joblib` |
| **Storage** | Amazon S3 (`order-risk-lake-29d3dc4919489296bf23d877cd`), Hive-style partitioned JSONL (`scored/dt=YYYY-MM-DD/`) |
| **Workflow** | Feature-branch → Pull Request → Squash-and-merge (`DATA-101` through `DATA-105`) |

## Repository Structure

```text
aws-realtime-ml-starter/
├── app/
│   ├── __init__.py
│   ├── model.py          # Synthetic training data, StandardScaler + LogisticRegression pipeline
│   ├── producer.py       # Publishes synthetic order events to Kafka topic `orders`
│   └── consumer.py       # Consumes, validates schema, scores risk, flushes JSONL batches to S3
├── infra/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   ├── s3.tf
│   ├── iam.tf            # Least-privilege S3 role (raw/* and scored/*) + SSM policy
│   ├── network.tf        # Custom VPC, public subnet, IGW, egress-only security group
│   └── ec2.tf
├── docker-compose.yml    # Single-node Kafka 4.4.0 KRaft broker
├── requirements.txt
└── README.md
```

## Validated Run Results

- **Model:** `StandardScaler` + `LogisticRegression(max_iter=500)` trained on 2,000 synthetic orders (`amount`, `items_count`, `account_age_days`, `is_international`, `hour_of_day`) — **0.885 holdout accuracy**.
- **Schema Guard:** Skipped an earlier smoke-test message (`ORD-1001`, offset `0`) missing feature fields instead of crashing the consumer loop.
- **Batch Scoring:** Produced **20 synthetic orders** (`offset=1` to `20`), scored **5 `HIGH` risk** and **15 `LOW` risk** (`RISK_THRESHOLD=0.7`), and uploaded **2 JSONL batches** of 10 records each to S3 under `scored/dt=2026-12-25/` with offsets committed after each upload.

## Engineering Notes & Issues Solved

1. **Kafka Docker volume ownership (UID `1000`):** The official `apache/kafka:4.4.0` image runs as non-root UID `1000`. Mounted data directories on EC2 required a one-time `chown` to UID `1000` so KRaft storage could initialize cleanly.
2. **Side-by-side Python 3.12 on Amazon Linux 2023:** Current PyPI wheels (`boto3`, `scikit-learn`, `confluent-kafka`) require Python 3.11+, while `/usr/bin/python3` stays on 3.9 for OS tools like `dnf`. Installing `python3.12` + `python3.12-pip` alongside system Python avoided breaking system tooling.
3. **Least-privilege IAM verification in action:** Initial uploads failed with `s3:PutObject AccessDenied` because `app/consumer.py` targeted `scored_orders/` while `infra/iam.tf` only allowed `raw/*` and `scored/*`. Aligning `S3_PREFIX` to `scored` resolved the error without widening IAM permissions — and because offsets weren't auto-committed, zero Kafka messages were lost during the retry.
4. **Memory budget on `t3.micro`:** Skipping `pandas`/`pyarrow` in favor of newline-delimited JSON (`jsonl`) batches plus a 2 GB swap file allowed Kafka and Python ML inference to coexist reliably inside `913 MiB` RAM.

## How to Run (On EC2 via Session Manager)

```bash
# 1. Start Kafka
sudo docker compose -f /home/ssm-user/order-risk-kafka/docker-compose.yml up -d

# 2. Activate Python 3.12 venv and install pinned dependencies
python3.12 -m venv .venv
source .venv/bin/activate
pip install --no-cache-dir --upgrade pip
pip install --no-cache-dir -r requirements.txt

# 3. Produce 20 synthetic orders to Kafka
python -m app.producer

# 4. Score orders and flush JSONL batches to S3 (Ctrl+C after uploads complete)
python -m app.consumer

# 5. Verify uploaded batches
aws s3 ls s3://<your-bucket-name>/scored/ --recursive
```

### Key Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker endpoint |
| `KAFKA_TOPIC` | `orders` | Input Kafka topic |
| `KAFKA_GROUP_ID` | `order-risk-scorer-v1` | Consumer group ID |
| `S3_BUCKET` | `order-risk-lake-29d3dc4919489296bf23d877cd` | Target S3 bucket |
| `S3_PREFIX` | `scored` | Must match `infra/iam.tf` (`raw/*` or `scored/*`) |
| `AWS_REGION` | `ap-south-1` | AWS region for `boto3` |
| `BATCH_SIZE` | `10` | Records per JSONL upload |
| `FLUSH_INTERVAL_SECONDS` | `15` | Max seconds before flushing a partial batch |
| `RISK_THRESHOLD` | `0.7` | Probability cutoff for `HIGH` risk label |

## Teardown

Empty the S3 bucket first (non-empty buckets block deletion), then destroy Terraform resources from `infra/` on your local machine:

```bash
aws s3 rm s3://<your-bucket-name> --recursive
cd infra && terraform destroy
```