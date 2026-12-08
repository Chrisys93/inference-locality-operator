| KV per replica | restarts | session copies in 24 h | in flight: requests / prompt tokens (share of KV) | evicted blocks | cached (truth) | own history, TTL 5 min: over / under / wrong | own history, TTL 1 h: over / under / wrong | own history, no TTL: over / under / wrong | last model only, TTL 5 min: over / under / wrong |
|---|---|---|---|---|---|---|---|---|---|
| 1M | none | 1 x 336 | 6.4 / 0.9M (7%) | 6,254,299 | 96.9% | 0.2% / 2.1% / 1.9% | 0.5% / 0.4% / 1.0% | 0.8% / 0.3% / 1.1% | 0.1% / 11.4% / 22.9% |
| 1M | none | 4 x 336 | 26.6 / 3.8M (31%) | 42,318,319 | 94.9% | 1.4% / 1.2% / 2.3% | 2.4% / 0.3% / 2.4% | 2.8% / 0.2% / 2.7% | 1.1% / 10.5% / 22.8% |
| 1M | none | 8 x 336 | 53.7 / 7.6M (63%) | 124,007,486 | 92.6% | 3.5% / 1.0% / 3.7% | 4.6% / 0.2% / 4.1% | 5.0% / 0.2% / 4.4% | 3.0% / 10.0% / 23.8% |
| 1M | every 4 h | 8 x 336 | 53.7 / 7.6M (63%) | 141,892,007 | 91.2% | 4.5% / 0.6% / 4.3% | 6.0% / 0.2% / 5.0% | 6.4% / 0.1% / 5.3% | 3.9% / 9.5% / 23.9% |
| 2M | none | 8 x 336 | 53.7 / 7.6M (32%) | 116,394,239 | 93.0% | 3.1% / 1.0% / 3.4% | 4.2% / 0.2% / 3.7% | 4.6% / 0.2% / 4.0% | 2.7% / 10.1% / 23.6% |
