# PredScale – Predictive Autoscaling for Kubernetes using ML

PredScale is a **predictive autoscaling system for Kubernetes** that proactively scales services based on **forecasted load**, rather than reacting after performance degrades.

It combines **Prometheus metrics**, an **event-driven Kafka pipeline**, and **machine learning models** to make intelligent scaling decisions ahead of time.

---

## 🚩 Problem Statement

Kubernetes’ default autoscaling mechanisms (such as HPA) are **reactive** — they scale only after CPU or latency crosses a threshold.  
This can lead to:
- Increased latency during sudden load spikes
- SLA violations
- Inefficient resource utilization

**PredScale addresses this by predicting future load** using historical metrics and scaling services *before* the spike occurs.

---

## 🧠 High-Level Architecture

```text
loadgen ──▶ http-demo (FastAPI workload)
                │
                ▼
           Prometheus
                │
                ▼
     Metrics Collector (PromQL)
                │
                ▼
              Kafka
                │
                ▼
     Autoscaler Worker + ML Service
                │
                ▼
        Kubernetes API (scale replicas)
