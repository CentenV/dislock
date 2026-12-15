| Request path | n | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|
| write (lock/unlock) via leader | 600 | 1.4 | 5.4 | 8.8 |
| write (lock/unlock) via follower (forwarded) | 600 | 2.3 | 6.7 | 10.7 |
| linearizable read via leader | 300 | 0.4 | 2.3 | 3.8 |
| linearizable read via follower (forwarded) | 300 | 0.8 | 3.3 | 4.6 |
| stale read via follower (local copy) | 300 | 0.2 | 0.4 | 1.1 |
