| Metric | Value |
|---|---|
| Leader killed | dislock-0 (term 1), 5.0s into the run |
| New leader | dislock-1 (term 2) |
| Client wrote to | dislock-1 (a follower; forwards to the leader) at ~20 req/s |
| Writes unavailable (gap between successful writes) | 1.21 s |
| Requests answered 503 during the outage (then retried) | 13 |
| Acknowledged writes | 617 |
| Killed node's process back (container restarted) | 2.8 s after the kill |
| ... rejoined and caught up | < 0.1 s (first poll) after its process was back |
| All 3 replicas hold exactly the acknowledged writes (none lost, none duplicated) | yes |
