# Real-Time Feature Pipeline Analysis

## 1. Batch vs. Streaming Comparison

### Methodology
We compared the features computed by the **Apache Flink** streaming pipeline against a **Pandas-based batch script**. The batch script processes the entire history of `user-events` collected from Kafka, while Flink processes events as they arrive, maintaining internal state across time windows.

### Divergences Observed
| Feature | Streaming Value (Flink) | Batch Value (Pandas) | Reason for Divergence |
| :--- | :--- | :--- | :--- |
| **User Click Rate (1h)** | May miss extremely late events | Includes all events | Flink's watermark (30s) drops events that arrive after the window is closed and finalized. |
| **View Velocity (15m/5m)** | Updates every 5 minutes | Computed post-hoc | Flink provides intermediate updates, whereas batch only gives the final count for the period. |
| **Category Affinity** | Temporal Join | Static Join | Flink's temporal join uses the metadata version *at the time of the event*, whereas a naive batch join might use the *latest* metadata version for all events. |

### Implications for ML Models
Divergences in feature values (often called **training-serving skew**) can lead to model performance degradation. If a model is trained on "perfect" batch data but served with "lossy" streaming data, its predictions may be biased. Our pipeline minimizes this by using event-time processing and watermarks, ensuring the streaming logic closely matches the batch logic.

## 2. Late Event Handling

### Evidence of Liveness
In the `user-events` stream, approximately **5% of events** were generated with a timestamp lag of 1-2 minutes. 

- **Watermark Strategy**: We used `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`.
- **Observation**: 
    - Events with a lag of < 30 seconds were correctly incorporated into their respective windows.
    - Events with a lag of > 30 seconds were logged as "late" by Flink and excluded from the window aggregate to maintain low latency.
- **Visual Evidence**: The dashboard shows "Feature Freshness" updating in real-time, even when late events are being produced, demonstrating that the pipeline does not stall waiting for delayed data.

### Impact of Watermark Tolerance
If we increased the watermark tolerance to 2 minutes, we would capture more late events, but the "latency" of our features (time to emission) would increase by the same amount. The 30-second threshold is a trade-off between **completeness** and **freshness**.

## 3. Infrastructure and Scalability
By using **Compacted Kafka Topics** for the Feature Store, we achieve:
1. **Low Latency**: Models can fetch the latest feature for a `user_id` using a simple point lookup.
2. **Recoverability**: If the dashboard or a consumer fails, it can replay the latest state from the beginning of the topic.
3. **Consistency**: Flink's stateful snapshots ensure that even during cluster restarts, feature computations resume from the exact point they left off.
