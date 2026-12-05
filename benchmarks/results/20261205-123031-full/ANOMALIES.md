# Anomalies in this run (added after the run; raw files unchanged)

The host (a laptop on AC power) went into idle sleep during the first scaling-noop trials. This run
predates the harness's sleep prevention (`caffeinate -i`) and the `hostSuspendedMs` field, both
added because of it. Evidence from `pmset -g log` (times +05:30):

```
18:00:38 Display is turned off
18:00:43 Entering Sleep state due to 'Idle Sleep' ... 2 secs
18:00:45 DarkWake from Deep Idle
18:00:55 Entering Sleep state due to 'Maintenance Sleep' ... 238 secs
18:04:53 DarkWake from Deep Idle
18:05:03 Entering Sleep state due to 'Maintenance Sleep' ... 50 secs
18:05:53 Wake from Deep Idle (user activity); awake until 18:16:18
```

| trial | window (harness log) | overlap | effect |
|---|---|---|---|
| scaling-noop-w1c4-t1 | 18:00:31–18:00:43 | display off, idle-sleep entry at the end | 388.7 tasks/s (the re-run with sleep prevention measured 800+); treat as invalid |
| scaling-noop-w1c4-t2 | 18:00:43–18:00:51 | 2 s sleep plus DarkWake (low-power) | 714.3 tasks/s; treat as invalid |
| scaling-noop-w1c4-t3 | 18:00:51–18:04:55 | 238 s sleep | 12.5 tasks/s. The sampler (monotonic clock) holds only 4.2 s of samples over a 240.8 s wall-clock window. The worker's `join` attempt passed its 60 s deadline in wall-clock time, was reaped as TIMED_OUT on wake and re-run. The late report was rejected with 409, as designed. All 300 runs SUCCEEDED; invariants held. |
| scaling-noop-w2c4-t1 | 18:04:55–18:05:55 | 50 s sleep | 55.6 tasks/s; p99 scheduling delay 53 s |

Every trial from scaling-noop-w2c4-t2 (18:05:55) onward ran while the machine was awake. The
correctness results of the affected trials (statuses, invariants, the TIMED_OUT recovery) are valid.
Their timings are not, and `docs/BENCHMARKS.md` uses the re-run with sleep prevention for numbers.
