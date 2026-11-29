# Interactive Brokers Test Fixtures

`order_report_responses.json` and `execution_end_responses.json` contain synthetic frames
constructed from the pinned `ibapi 5.0.0`
[protobuf definitions](https://docs.rs/crate/ibapi/5.0.0/source/src/proto/protobuf.rs) and
[message IDs](https://docs.rs/crate/ibapi/5.0.0/source/src/messages.rs). These frames are not captured
TWS or Gateway responses. The dependency keeps its protobuf types and stub client private, so the
tests send these frames through its public TCP client.

Each response includes its length prefix and protobuf message ID, which includes the protocol's
offset of 200:

| Request          | Outgoing ID | Incoming IDs  |
| ---------------- | ----------- | ------------- |
| Start API        | 271         | 209, 215      |
| Contract details | 209         | 210, 252      |
| All open orders  | 216         | 205, 205, 253 |
| Completed orders | 299         | 301, 302      |
| Executions       | 207         | 211, 259, 255 |
| Positions        | 274         | 271, 272      |
| Cancel positions | 275         |               |
| Historical data  | 220         | 204, 217, 308 |
| Historical ticks | 296         | 204, 298      |

The entry `PERM-10` is a filled buy market order completed at `20260924 12:02:04 UTC`. The open
exits `PERM-11` and `PERM-12` are a sell stop and sell limit. Both reference parent order 1 and
client 7, and share the `EXIT-1` OCA group with reduce-with-block behavior. The account `DU123`
is synthetic. The terminal-response negative case changes the first exit's status from
`Submitted` to `Cancelled` without changing the frame length.

The execution end reply closes an executions request with no fills.

`position_report_responses.json`, `execution_responses.json` and `mass_status_responses.json`
hold replies captured from IB paper Gateway (server version 225) on 2026-11-30 after a market buy
of one February 2027 COMEX gold future, contract ID `765079322`, filled at 3688.2: its position,
its execution with the commission report, and its completed order. They keep only that contract's
frames, with the account replaced by `DU123` and the order's submitter by `tester`, and their start
API reply is synthetic. The mass status fixture holds them in the order startup requests them,
without the commission report, so startup reads the positions twice. Each reply carries the ID of
its request.

`historical_bar_responses.json`, `historical_tick_responses.json`,
`historical_raw_symbol_bar_responses.json` and `historical_raw_symbol_tick_responses.json` hold
replies captured from IB paper Gateway (server version 225) on 2026-11-29 for the February 2027
COMEX gold future, contract ID `765079322`, from `2026-11-25 14:00` to `17:00 UTC`. After IB's
notice that up-to-the-second data needs an API subscription, they hold four `1-HOUR` `TRADES`
bars and the last 1,000 `TRADES` ticks before the end. The raw symbol fixtures request
`GCG7.COMEX`, so two contract details replies precede their bars and ticks. Their start API reply
is synthetic, so no account appears.

The synthetic fixtures prove collection, filtering, and linking against the pinned client. They do
not establish conformance with real venue payloads. Captured venue responses are still required to
meet the adapter guide's valid-fixture sourcing requirement and to validate the full wire format.
