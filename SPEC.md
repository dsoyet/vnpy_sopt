# SOPT gateway

Use vn.py and the bundled SOPT 3.7.1 API. Keep Windows x64 wheels. Release
the GIL while joining native callback threads. Close once and stop timers.
Track TD authentication, login, trading day, settlement and MD login separately.
Reconnect with fresh request IDs, contracts and snapshots, restore subscriptions
and consume private stream replay. Confirm current-day orders and trades with
separate completed queries before enabling trading. Preserve newer live reports
during these queries. Report trade coverage only for the
current trading day. Earlier journal entries are locally observed history.
Release unused market subscriptions. Never repeat trades or cancellations.

Scope state to one gateway and investor. Publish only complete successful
current batches. Reject malformed, foreign or stale responses. Empty positions
require a final response. Empty accounts or contracts are failures. Bound query
waits and retry reads on the timer. Preserve Balance, Available and signed
OptionValue separately and expose equity as Balance plus OptionValue.
Use the instrument multiplier, price tick, directional units and limit bounds.
Keep rights and obligations separate, exclude covered and constrained holdings
from ordinary close availability. Use the reported trading day and milliseconds.

Bridge uses ordinary SSE/SZSE ETF option DAY limit orders with OPEN/CLOSE.
Check buy premium and positive opening funds against fresh broker availability.
Delegate margin to the broker. No futures close buckets or night sessions.
Distinguish explicit rejection from missing acknowledgement. Correlate fills
by exchange and system ID, including out-of-order callbacks. No exercise,
combination trading or locking. Consumers own authorization, snapshot freshness,
persistence, idempotency and reconciliation.
