// Minimal Prometheus exposition (hand-rolled, same semantics as Rust/Go/Python).
const BUCKETS = [0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0];

export class Metrics {
  constructor() {
    this.counters = new Map();
    this.bucketCounts = new Array(BUCKETS.length).fill(0);
    this.durationSum = 0;
    this.durationCount = 0;
  }

  inc(endpointId, status) {
    const key = `${endpointId}|${status}`;
    this.counters.set(key, (this.counters.get(key) || 0) + 1);
  }

  observe(seconds) {
    this.durationSum += seconds;
    this.durationCount += 1;
    for (let i = 0; i < BUCKETS.length; i++) {
      if (seconds <= BUCKETS[i]) {
        this.bucketCounts[i] += 1;
        break;
      }
    }
  }

  render() {
    const lines = [
      '# HELP webhook_delivery_total Deliveries by endpoint and outcome',
      '# TYPE webhook_delivery_total counter',
    ];
    for (const key of [...this.counters.keys()].sort()) {
      const [endpointId, status] = key.split('|');
      lines.push(`webhook_delivery_total{endpoint_id="${endpointId}",status="${status}"} ${this.counters.get(key)}`);
    }
    lines.push(
      '# HELP webhook_delivery_duration_seconds Duration of delivery HTTP calls',
      '# TYPE webhook_delivery_duration_seconds histogram',
    );
    let cumulative = 0;
    BUCKETS.forEach((le, i) => {
      cumulative += this.bucketCounts[i];
      lines.push(`webhook_delivery_duration_seconds_bucket{le="${le}"} ${cumulative}`);
    });
    lines.push(`webhook_delivery_duration_seconds_bucket{le="+Inf"} ${this.durationCount}`);
    lines.push(`webhook_delivery_duration_seconds_sum ${this.durationSum}`);
    lines.push(`webhook_delivery_duration_seconds_count ${this.durationCount}`);
    return lines.join('\n') + '\n';
  }
}
