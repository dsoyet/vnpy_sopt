# SOPT gateway

Use vn.py and official SOPT 3.7.5_P2. Keep Windows x64 wheels. Release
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
by exchange and system ID, including out-of-order callbacks. No
combination trading. Consumers own authorization, snapshot freshness,
persistence, idempotency and reconciliation.

Build isolated Windows x64 wheels for PRO (traderAPI_3.7.5_P2_20260806.zip)
and CP (traderAPI_3.7.5_P2_CP_20260625.zip). Share the four identical x64
headers, C++ bindings and Python gateway. Select only the matching DLLs and
import libraries at build time. Rebuild and verify ABI, requests and callbacks.
Both targets use ReqQrySecInvestorPosition for independent securities snapshots
and enforce the same availability checks. Fail closed on unverifiable holdings.
Expose build identity, gateway version and both native API versions. Preserve
official terminal reporting and Bridge compatibility.

Support explicit covered call open/close, securities lock/unlock, exercise
and withdrawal with separate holdings, queries and correlated reports.
Validate exchange rules, units, exercise window and broker resources. Reject
unverifiable requests. Rate limit queries and submissions, pause new risk on
stale state, disconnection or uncertain results while retaining safe cancels.
Distinguish acceptance, confirmation, rejection, partial and uncertain results
from execution and settlement. Never automatically exercise or resubmit.

Expose record_snapshot(table) for securities, locked, locks and positions,
with normalized rows, trading day, completion time and validity. Only a final
successful current batch may establish an empty result. Schedule periodic
and requested reads together. Invalidate affected data on submission,
reports, fills and disconnect. Publish ordinary and covered buckets separately.
Check active reservations against available holdings and broker freezes.
SSE covered opens consume locked securities, SZSE uses available securities.

Before native lock/unlock submission allow the caller to persist the business
key. Resolve submitted, confirmed, rejected and uncertain outcomes by matching
the investor, day, session, reference and operation details against callbacks
or complete history. Absence is never rejection. Keep cancellation independent.
Expose the same pre-send correlation for orders. No automatic replay of writes.
