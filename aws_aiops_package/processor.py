# Predictive AIOps Lambda Processor
# - Consumes Kinesis records (CloudWatch Logs subscription or plain text lines)
# - Parses logs to (timestamp, level, message)
# - Features: level_score, message_length
# - IsolationForest for per-event anomalies
# - Spike detection (ERROR count in WINDOW_SECONDS) using DynamoDB atomic counters
# - Writes anomalies to S3 and publishes a summary to SNS

import os, io, json, gzip, base64, re, time, uuid
from datetime import datetime, timezone
from typing import List, Tuple
import boto3
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest
from dateutil import tz

# ---- Environment ----
OUT_BUCKET = os.environ.get("OUT_BUCKET")
ARTIFACTS_BUCKET = os.environ.get("ARTIFACTS_BUCKET", "")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
DDB_TABLE = os.environ.get("DDB_TABLE", "")
ERROR_THRESHOLD = int(os.environ.get("ERROR_THRESHOLD", "3"))
WINDOW_SECONDS = int(os.environ.get("WINDOW_SECONDS", "30"))

s3 = boto3.client("s3")
sns = boto3.client("sns") if SNS_TOPIC_ARN else None
ddb = boto3.client("dynamodb") if DDB_TABLE else None

LEVEL_MAP = {"INFO":1, "WARNING":2, "ERROR":3, "CRITICAL":4}
LOG_PATTERN = re.compile(r"(\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2})\\s+(\\w+)\\s+(.+)")

_model = None  # cached across invocations

def _load_model_or_none():
    global _model
    if _model is not None:
        return _model
    # Try to load an artifact from S3 (optional)
    if ARTIFACTS_BUCKET:
        try:
            obj = s3.get_object(Bucket=ARTIFACTS_BUCKET, Key="model/model.joblib")
            import joblib, tempfile
            with tempfile.NamedTemporaryFile(delete=False) as tmp:
                tmp.write(obj["Body"].read())
                tmp.flush()
                _model = joblib.load(tmp.name)
                return _model
        except Exception as e:
            print(f"[INFO] No model artifact found or failed to load: {e}")
    return None

def _train_if_needed(df_feat: pd.DataFrame, contamination: float = 0.03):
    """Train a quick IsolationForest on-the-fly when no artifact present."""
    feats = df_feat[["level_score","message_length"]].to_numpy()
    model = IsolationForest(contamination=contamination, random_state=42)
    model.fit(feats)
    return model

def parse_cloudwatch_logs_payload(payload: bytes) -> List[str]:
    """Try to gunzip+json-decode CloudWatch Logs subscription record into messages.
       Returns list of text lines. If parsing fails, return empty list."""
    try:
        data = gzip.decompress(payload)
        j = json.loads(data)
        msgs = []
        if j.get("messageType") == "DATA_MESSAGE":
            for ev in j.get("logEvents", []):
                m = ev.get("message", "").strip()
                if m:
                    msgs.append(m)
        return msgs
    except Exception as e:
        return []

def parse_plain_text(payload: bytes) -> List[str]:
    try:
        s = payload.decode("utf-8", errors="ignore").strip()
        if not s:
            return []
        # Allow batches separated by newlines
        return [ln for ln in s.splitlines() if ln.strip()]
    except Exception:
        return []

def parse_kinesis_event(event) -> List[str]:
    """Extract list of log lines from Kinesis event (supports CW Logs or plain text)."""
    lines = []
    for rec in event.get("Records", []):
        b = base64.b64decode(rec["kinesis"]["data"])
        msg_lines = parse_cloudwatch_logs_payload(b)
        if not msg_lines:
            msg_lines = parse_plain_text(b)
        lines.extend(msg_lines)
    return lines

def parse_lines_to_df(lines: List[str]) -> pd.DataFrame:
    rows = []
    for ln in lines:
        m = LOG_PATTERN.match(ln)
        if not m:
            # If the line doesn't have explicit level, default to INFO with entire line as message with now timestamp
            ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            rows.append([ts, "INFO", ln])
            continue
        ts, level, msg = m.groups()
        rows.append([ts, level.upper(), msg])
    if not rows:
        return pd.DataFrame(columns=["timestamp","level","message"])
    df = pd.DataFrame(rows, columns=["timestamp","level","message"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
    df = df.dropna(subset=["timestamp"]).sort_values("timestamp").reset_index(drop=True)
    return df

def featureize(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["level_score"] = out["level"].map(LEVEL_MAP).fillna(0).astype(int)
    out["message_length"] = out["message"].str.len().clip(upper=4096).fillna(0).astype(int)
    return out

def run_isolation_forest(df_feat: pd.DataFrame, contamination: float = 0.03):
    model = _load_model_or_none()
    if model is None:
        model = _train_if_needed(df_feat, contamination=contamination)
    feats = df_feat[["level_score","message_length"]].to_numpy()
    labels = model.predict(feats)  # 1 normal, -1 anomaly
    scores = -model.decision_function(feats)  # higher => more anomalous
    out = df_feat.copy()
    out["anomaly_label"] = labels
    out["anomaly_score"] = scores
    return out

def bucket_epoch(ts: pd.Timestamp, window: int) -> int:
    # floor to N-second window
    ep = int(ts.timestamp())
    return ep - (ep % window)

def spike_detection_with_ddb(df: pd.DataFrame, level="ERROR", window=30, threshold=3):
    """Use DynamoDB atomic counters to maintain rolling error counts per window.
       Returns list of spike windows that exceed threshold with counts."""
    if df.empty or not DDB_TABLE:
        return []
    spikes = []
    # group by window
    ddf = df[df["level"]==level]
    for _, row in ddf.iterrows():
        w = bucket_epoch(row["timestamp"], window)
        pk = "global"  # can be service-scoped if you extract service name
        # Update counter
        resp = ddb.update_item(
            TableName=DDB_TABLE,
            Key={"pk":{"S": pk}, "ts":{"N": str(w)}},
            UpdateExpression="ADD #c :inc",
            ExpressionAttributeNames={"#c":"count"},
            ExpressionAttributeValues={":inc":{"N":"1"}},
            ReturnValues="UPDATED_NEW"
        )
        cnt = int(resp["Attributes"]["count"]["N"])
        if cnt > threshold:
            spikes.append({"pk": pk, "window_start": w, "count": cnt})
    return spikes

def write_csv_to_s3(df: pd.DataFrame, key_prefix: str) -> str:
    if df.empty:
        return ""
    now = datetime.now(timezone.utc)
    key = f"{key_prefix}/year={now.year}/month={now.month:02d}/day={now.day:02d}/anomalies_{now.strftime('%H%M%S')}_{uuid.uuid4().hex[:8]}.csv"
    buf = io.StringIO()
    df.to_csv(buf, index=False)
    s3.put_object(Bucket=OUT_BUCKET, Key=key, Body=buf.getvalue().encode("utf-8"))
    return key

def publish_sns(subject: str, message: str):
    if not sns:
        return
    try:
        sns.publish(TopicArn=SNS_TOPIC_ARN, Subject=subject[:100], Message=message[:240000])
    except Exception as e:
        print(f"[WARN] SNS publish failed: {e}")

def lambda_handler(event, context):
    lines = parse_kinesis_event(event)
    if not lines:
        return {"ok": True, "message": "no lines"}

    df = parse_lines_to_df(lines)
    df_feat = featureize(df)
    scored = run_isolation_forest(df_feat)

    anomalies = scored[scored["anomaly_label"]==-1].sort_values("anomaly_score", ascending=False)
    spikes = spike_detection_with_ddb(df, level="ERROR", window=WINDOW_SECONDS, threshold=ERROR_THRESHOLD)

    # Write anomalies to S3
    key = ""
    if not anomalies.empty and OUT_BUCKET:
        key = write_csv_to_s3(anomalies[["timestamp","level","message","level_score","message_length","anomaly_score"]], key_prefix="anomalies")

    # Build summary
    summary_lines = []
    summary_lines.append(f"Parsed: {len(df)} lines")
    summary_lines.append(f"Anomalies: {len(anomalies)}")
    if key:
        summary_lines.append(f"S3 key: s3://{OUT_BUCKET}/{key}")
    if spikes:
        summary_lines.append("Error spikes:")
        for s in spikes[:10]:
            w = datetime.fromtimestamp(s["window_start"], tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S%z")
            summary_lines.append(f" - {w} : {s['count']} ERROR logs")

    message = "\n".join(summary_lines)
    if len(anomalies) > 0 or len(spikes) > 0:
        publish_sns(subject="Predictive AIOps Alert", message=message)

    return {"ok": True, "lines": len(df), "anomalies": len(anomalies), "spikes": len(spikes), "s3_key": key}
