# TradeRace

TradeRace is an in-memory execution-engine benchmark. A strategy assigns a
stable ID to every logical intent. The simulated exchange treats that ID as an
idempotency key and atomically stores the first execution, so retries can be
sent after an ambiguous network outcome without creating another economic
execution.

The fault simulator scripts requests as successful, failed before processing,
or executed with the response lost. Optional gates make concurrent retry and
reconciliation interleavings deterministic. The order store uses per-order
locking, and bulk reconciliation uses a capped worker pool.

Run validation with:

```text
go test ./... -count=1
go test -race ./... -count=1
go test ./... -run 'TestRetryAndReconciliationRace|TestManyConcurrentRecoveries' -count=100
```
