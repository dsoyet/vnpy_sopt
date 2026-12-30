from collections.abc import Callable
from datetime import datetime
from typing import Any

import pytest


from vnpy.event import EventEngine
from vnpy.trader.constant import (
    Direction,
    Exchange,
    Offset,
    OrderType,
    Status,
)
from vnpy.trader.object import (
    OrderData,
    OrderRequest,
    PositionData,
    TickData,
)

from vnpy_sopt.api import (
    THOST_FTDC_D_Buy,
    THOST_FTDC_OF_Open,
    THOST_FTDC_OPT_LimitPrice,
    THOST_FTDC_OST_NoTradeQueueing,
    THOST_FTDC_PD_Long,
    THOST_FTDC_TC_GFD,
    THOST_FTDC_VC_AV,
)
from vnpy_sopt.gateway.sopt_gateway import (
    CHINA_TZ,
    SoptGateway,
    SoptMdApi,
    SoptTdApi,
)


class Sink:
    def __init__(self) -> None:
        self.logs: list[str] = []
        self.ticks: list[TickData] = []
        self.orders: list[OrderData] = []
        self.positions: list[PositionData] = []

    def attach(self, gateway: SoptGateway) -> None:
        gateway.write_log = self.logs.append
        gateway.on_tick = self.ticks.append
        gateway.on_order = self.orders.append
        gateway.on_position = self.positions.append


class CallRecorder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def patch(
        self, monkeypatch: pytest.MonkeyPatch, api: object, names: list[str]
    ) -> None:
        for name in names:
            monkeypatch.setattr(api, name, self.make_stub(name))

    def make_stub(self, name: str) -> Callable[..., int]:
        def stub(*args: Any) -> int:
            self.calls.append((name, args[0] if args else None))
            return 0

        return stub

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


TD_METHODS: list[str] = [
    "createFtdcTraderApi",
    "subscribePrivateTopic",
    "subscribePublicTopic",
    "registerFront",
    "init",
    "exit",
    "reqAuthenticate",
    "reqSettlementInfoConfirm",
    "reqUserLogin",
    "reqQryInstrument",
    "reqQryOrder",
    "reqQryTrade",
    "reqOrderInsert",
    "reqOrderAction",
    "reqQryTradingAccount",
    "reqQryInvestorPosition",
]

MD_METHODS: list[str] = [
    "createFtdcMdApi",
    "registerFront",
    "init",
    "exit",
    "reqUserLogin",
    "subscribeMarketData",
    "unSubscribeMarketData",
]


@pytest.fixture
def sink() -> Sink:
    return Sink()


@pytest.fixture
def recorder() -> CallRecorder:
    return CallRecorder()


@pytest.fixture
def gateway(
    sink: Sink, recorder: CallRecorder, monkeypatch: pytest.MonkeyPatch
) -> SoptGateway:
    engine: EventEngine = EventEngine()
    gateway: SoptGateway = SoptGateway(engine, "SOPT")
    sink.attach(gateway)
    recorder.patch(monkeypatch, gateway.td_api, TD_METHODS)
    recorder.patch(monkeypatch, gateway.md_api, MD_METHODS)
    return gateway


@pytest.fixture
def td_api(gateway: SoptGateway) -> SoptTdApi:
    return gateway.td_api


@pytest.fixture
def md_api(gateway: SoptGateway) -> SoptMdApi:
    return gateway.md_api


def instrument(**fields: Any) -> dict:
    return dict(
        dict(
            ProductClass="7",
            InstrumentID="10004829",
            InstrumentName="Test",
            UnderlyingInstrID="510050",
            VolumeMultiple=10000,
            PriceTick=0.0001,
            ExchangeID="SSE",
            OptionsType="1",
            DeliveryYear=2026,
            DeliveryMonth=12,
            ExpireDate="20261223",
            InstrumentCode="510050C2612M02500",
            StrikePrice=2.5,
            IsTrading=1,
            MinLimitOrderVolume=1,
            MaxLimitOrderVolume=50,
            MinBuyVolume=1,
            MinSellVolume=1,
        ),
        **fields,
    )


def login(td: SoptTdApi) -> None:
    td.userid = "test"
    td.brokerid = "9999"
    td.next_query = 0
    td.onFrontConnected()
    td.onRspAuthenticate({"UserID": "test"}, {}, td.reqid, True)
    td.onRspUserLogin(
        dict(
            TradingDay="20240315",
            BrokerID="9999",
            UserID="test",
            FrontID=1,
            SessionID=2,
            MaxOrderRef="6",
        ),
        {},
        td.reqid,
        True,
    )
    td.onRspSettlementInfoConfirm({}, {}, td.reqid, True)


@pytest.fixture
def ready(td_api: SoptTdApi, recorder: CallRecorder) -> SoptTdApi:
    login(td_api)
    td_api.onRspQryInstrument(instrument(), {}, td_api.reqid, False)
    assert not td_api.gateway.contracts
    td_api.onRspQryInstrument({}, {}, td_api.reqid, True)
    td_api.next_query = 0
    recorder.calls.clear()
    return td_api


def order_request() -> OrderRequest:
    return OrderRequest(
        symbol="10004829",
        exchange=Exchange.SSE,
        direction=Direction.LONG,
        type=OrderType.LIMIT,
        volume=2,
        price=0.05,
        offset=Offset.OPEN,
    )


def depth_data(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "InstrumentID": "10004829",
        "UpdateTime": "09:30:00",
        "UpdateMillisec": 500,
        "TradingDay": "20240315",
        "ActionDay": "19990101",
        "ClosePrice": 0,
        "Volume": 10,
        "Turnover": 30000,
        "OpenInterest": 100,
        "LastPrice": 0.05,
        "UpperLimitPrice": 0.08,
        "LowerLimitPrice": 0.02,
        "OpenPrice": 0.045,
        "HighestPrice": 0.055,
        "LowestPrice": 0.04,
        "PreClosePrice": 0.048,
        "BidPrice1": 0.049,
        "AskPrice1": 0.051,
        "BidVolume1": 5,
        "AskVolume1": 6,
        "BidPrice2": 0.048,
        "BidPrice3": 0.047,
        "BidPrice4": 0.046,
        "BidPrice5": 0.045,
        "AskPrice2": 0.052,
        "AskPrice3": 0.053,
        "AskPrice4": 0.054,
        "AskPrice5": 0.055,
        "BidVolume2": 1,
        "BidVolume3": 1,
        "BidVolume4": 1,
        "BidVolume5": 1,
        "AskVolume2": 1,
        "AskVolume3": 1,
        "AskVolume4": 1,
        "AskVolume5": 1,
    }
    data.update(overrides)
    return data


def rtn_order(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "InstrumentID": "10004829",
        "ExchangeID": "SSE",
        "InsertDate": "20240315",
        "InsertTime": "09:30:00",
        "OrderStatus": THOST_FTDC_OST_NoTradeQueueing,
        "FrontID": 1,
        "SessionID": 2,
        "OrderRef": "7",
        "OrderPriceType": THOST_FTDC_OPT_LimitPrice,
        "TimeCondition": THOST_FTDC_TC_GFD,
        "VolumeCondition": THOST_FTDC_VC_AV,
        "Direction": THOST_FTDC_D_Buy,
        "CombOffsetFlag": THOST_FTDC_OF_Open,
        "LimitPrice": 0.05,
        "VolumeTotalOriginal": 2,
        "VolumeTraded": 0,
        "OrderSysID": "SYS1",
    }
    data.update(overrides)
    return data


def position_data(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "InstrumentID": "10004829",
        "PosiDirection": THOST_FTDC_PD_Long,
        "HedgeFlag": "1",
        "StrikeFrozen": 0,
        "AbandonFrozen": 0,
        "CombPosition": 0,
        "TodayPosition": 2,
        "Position": 5,
        "PositionProfit": 12.5,
        "PositionCost": 2500,
        "ShortFrozen": 1,
        "LongFrozen": 4,
    }
    data.update(overrides)
    return data


def test_connect_prefixes_bare_address(
    gateway: SoptGateway, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: dict[str, str] = {}
    monkeypatch.setattr(
        gateway.td_api, "connect", lambda *args: seen.__setitem__("td", args[0])
    )
    monkeypatch.setattr(
        gateway.md_api, "connect", lambda *args: seen.__setitem__("md", args[0])
    )

    setting: dict[str, Any] = dict.fromkeys(SoptGateway.default_setting, "test")
    setting["交易服务器"] = "127.0.0.1:41205"
    setting["行情服务器"] = "tcp://127.0.0.1:41213"
    gateway.connect(setting)

    assert seen["td"] == "tcp://127.0.0.1:41205"
    assert seen["md"] == "tcp://127.0.0.1:41213"


def test_order_and_rejection(
    ready: SoptTdApi, sink: Sink, recorder: CallRecorder
) -> None:
    enable_trading(ready)
    recorder.calls.clear()
    assert ready.send_order(order_request()) == "SOPT.1_2_7"
    payload = recorder.calls[0][1]
    assert payload["OrderRef"] == "7" and payload["CombHedgeFlag"] == "1"
    assert sink.orders[0].status == Status.SUBMITTING
    ready.onRspOrderInsert(payload, {}, ready.reqid, True)
    assert len(sink.orders) == 1
    ready.onErrRtnOrderInsert(payload, {"ErrorID": 42})
    assert sink.orders[-1].status == Status.REJECTED


@pytest.mark.parametrize(
    ("status", "submit", "expected"),
    [
        ("a", "0", Status.SUBMITTING),
        ("3", "3", Status.NOTTRADED),
        ("1", "3", Status.PARTTRADED),
        ("0", "3", Status.ALLTRADED),
        ("5", "3", Status.CANCELLED),
        ("5", "4", Status.REJECTED),
        ("3", "5", Status.NOTTRADED),
        ("2", "3", Status.CANCELLED),
    ],
)
def test_order_reports(
    ready: SoptTdApi, sink: Sink, status: str, submit: str, expected: Status
) -> None:
    ready.onRtnOrder(rtn_order(OrderStatus=status, OrderSubmitStatus=submit))
    order = sink.orders[0]
    assert order.orderid == "1_2_7" and order.status == expected
    assert order.datetime == datetime(2024, 3, 15, 9, 30, tzinfo=CHINA_TZ)


def test_trade_before_order_and_replay(ready: SoptTdApi) -> None:
    fills = []
    ready.gateway.on_trade = fills.append
    trade = dict(
        ExchangeID="SSE",
        InstrumentID="10004829",
        OrderSysID=" SYS1",
        TradeID="12",
        TradeDate="20240315",
        TradeTime="09:31:01",
        Price=0.05,
        Volume=2,
        OffsetFlag="0",
        Direction="0",
    )
    ready.onRtnTrade(trade)
    assert not fills
    ready.onRtnOrder(rtn_order())
    ready.onRtnTrade(trade)
    assert len(fills) == 1 and fills[0].orderid == "1_2_7"


def test_positions(ready: SoptTdApi, sink: Sink) -> None:
    ready.query_position()
    ready.onRspQryInvestorPosition(
        position_data(StrikeFrozen=1), {}, ready.reqid, False
    )
    ready.onRspQryInvestorPosition(
        position_data(PosiDirection="3", HedgeFlag="4"), {}, ready.reqid, False
    )
    assert not sink.positions
    ready.onRspQryInvestorPosition({}, {}, ready.reqid, True)
    long, short = sink.positions
    assert long.direction == Direction.LONG and long.volume == 5 and long.frozen == 2
    assert long.price == 0.05 and long.pnl == 12.5 and long.yd_volume == 0
    assert short.direction == Direction.SHORT and short.frozen == 5


@pytest.mark.parametrize(
    "bad",
    [
        dict(InstrumentID="bad"),
        dict(InvestorID="other"),
        dict(Position=-1),
        dict(PositionProfit=float("nan")),
    ],
)
def test_bad_row_invalidates_batch(ready: SoptTdApi, sink: Sink, bad: dict) -> None:
    ready.query_position()
    ready.onRspQryInvestorPosition(position_data(), {}, ready.reqid, False)
    ready.onRspQryInvestorPosition(position_data(**bad), {}, ready.reqid, False)
    ready.onRspQryInvestorPosition({}, {}, ready.reqid, True)
    assert not sink.positions


def test_stale_and_timeout(ready: SoptTdApi, sink: Sink) -> None:
    ready.query_position()
    old = ready.reqid
    ready.deadline = 0
    ready.onRspQryInvestorPosition(position_data(), {}, old, True)
    ready.next_query = 0
    ready.query_position()
    ready.onRspQryInvestorPosition(position_data(), {}, old, True)
    ready.onRspError({"ErrorID": 1}, ready.reqid, True)
    ready.onRspQryInvestorPosition(position_data(), {}, ready.reqid, True)
    assert not sink.positions


def test_auth_disconnect_and_release(
    gateway: SoptGateway, recorder: CallRecorder
) -> None:
    gateway.connect(dict.fromkeys(gateway.default_setting, "test"))
    td = gateway.td_api
    td.onFrontConnected()
    old = td.reqid
    td.onFrontDisconnected(1)
    td.onFrontConnected()
    td.onRspAuthenticate({"UserID": "test"}, {}, old, True)
    td.onRspAuthenticate({}, {"ErrorID": 63}, td.reqid, True)
    assert "reqUserLogin" not in recorder.names()
    gateway.close()
    gateway.close()
    assert recorder.names().count("exit") == 2


@pytest.mark.parametrize(
    "key,value",
    [
        ("volume", 1.5),
        ("volume", 51),
        ("offset", Offset.CLOSETODAY),
        ("price", 0.00012),
        ("type", OrderType.MARKET),
    ],
)
def test_invalid_order(
    ready: SoptTdApi, key: str, value: Any, recorder: CallRecorder
) -> None:
    req = order_request()
    setattr(req, key, value)
    with pytest.raises(ValueError):
        ready.send_order(req)
    assert not recorder.calls


def test_depth_without_time_is_ignored(
    md_api: SoptMdApi, sink: Sink, ready: SoptTdApi
) -> None:
    md_api.login_status = True
    md_api.onRtnDepthMarketData(depth_data(UpdateTime=""))

    assert sink.ticks == []


def test_depth_without_contract_is_ignored(
    md_api: SoptMdApi, sink: Sink, ready: SoptTdApi
) -> None:
    md_api.login_status = True
    md_api.onRtnDepthMarketData(depth_data(InstrumentID="unknown"))

    assert sink.ticks == []


def test_depth_uses_trading_day(
    md_api: SoptMdApi, sink: Sink, ready: SoptTdApi
) -> None:
    md_api.login_status = True
    md_api.onRtnDepthMarketData(depth_data(UpdateMillisec=523))

    tick: TickData = sink.ticks[0]
    assert tick.exchange == Exchange.SSE
    assert tick.datetime == datetime(2024, 3, 15, 9, 30, 0, 523000, tzinfo=CHINA_TZ)
    assert tick.last_price == 0.05
    assert tick.extra["trading_active"] is True
    assert tick.extra["market_closed"] is False


def test_close_without_connection_does_not_exit(
    td_api: SoptTdApi,
    md_api: SoptMdApi,
    recorder: CallRecorder,
) -> None:
    td_api.close()
    md_api.close()

    assert recorder.calls == []


def test_recovery_queries_preserve_live_order(ready: SoptTdApi, sink: Sink) -> None:
    states = {}
    ready.gateway.observe_state = states.update
    ready.poll()
    ready.onRspQryOrder(rtn_order(), {}, ready.reqid, False)
    assert not sink.orders and not states
    ready.onRtnOrder(rtn_order(OrderStatus="0", VolumeTraded=2))
    ready.onRspQryOrder({}, {}, ready.reqid, True)
    assert states["orders_initialized"] and sink.orders[-1].status == Status.ALLTRADED
    ready.next_query = 0
    ready.poll()
    ready.onRspQryTrade({}, {"ErrorID": 7}, ready.reqid, True)
    assert not states.get("trades_initialized")
    ready.next_query = 0
    ready.poll()
    ready.onRspQryTrade({}, {}, ready.reqid, True)
    assert states["trades_initialized"]


def test_uncertain_submission_can_be_reconciled(
    ready: SoptTdApi, sink: Sink, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ready, "reqOrderInsert", lambda *_: -1)
    req = order_request()
    enable_trading(ready)
    req.reference = "test-reference"
    assert not ready.send_order(req)
    assert not sink.orders
    ready.onRtnOrder(rtn_order())
    assert ready.gateway.reported_order(req.reference).status == Status.NOTTRADED


@pytest.mark.parametrize(
    "row", [{}, {"AccountID": "other"}, {"Available": float("nan")}]
)
def test_invalid_account(ready: SoptTdApi, row: dict) -> None:
    states = {}
    ready.gateway.observe_state = states.update
    ready.query_account()
    if row:
        row = dict(
            dict(
                AccountID="test",
                CurrencyID="CNY",
                Available=1,
                Balance=2,
                OptionValue=0,
                FrozenCommission=0,
                FrozenCash=0,
                FrozenMargin=0,
            ),
            **row,
        )
    ready.onRspQryTradingAccount(row, {}, ready.reqid, True)
    assert states["account_initialized"] is False


def test_md_zero_id_pending_login(
    md_api: SoptMdApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    md = md_api
    md.userid, md.brokerid = "user", "1010"
    data = {"UserID": md.userid, "BrokerID": md.brokerid}
    md.onRspUserLogin(data, {}, 0, True)
    assert not md.login_status
    md.onFrontConnected()
    first = md.reqid
    md.onFrontDisconnected(1)
    md.onRspUserLogin(data, {}, 0, True)
    assert not md.login_status
    md.onFrontConnected()
    md.onRspUserLogin(data, {}, first, True)
    md.onRspUserLogin(data, {}, 0, False)
    assert not md.login_status
    md.onRspUserLogin(data, {}, 0, True)
    assert md.login_status
    md.onRspUserLogin({}, {"ErrorID": 1}, 0, True)
    assert md.login_status

    md.onFrontDisconnected(1)
    monkeypatch.setattr(md, "reqUserLogin", lambda *_: -1)
    md.onFrontConnected()
    md.onRspUserLogin(data, {}, 0, True)
    assert not md.login_status


@pytest.mark.parametrize("field", ["UserID", "BrokerID"])
def test_md_zero_id_rejects_foreign_login(md_api: SoptMdApi, field: str) -> None:
    md_api.onFrontConnected()
    md_api.onRspUserLogin({field: "foreign"}, {}, 0, True)
    assert not md_api.login_status
    md_api.onRspUserLogin({"TradingDay": "20261228"}, {}, 0, True)
    assert not md_api.login_status


def test_md_reconnect_restores_only_live_leases(
    ready: SoptTdApi, recorder: CallRecorder
) -> None:
    from vnpy.trader.object import SubscribeRequest

    gate = ready.gateway
    md = gate.md_api
    req = SubscribeRequest("10004829", Exchange.SSE)
    gate.subscribe(req)
    md.onFrontConnected()
    first = md.reqid
    md.onFrontDisconnected(1)
    md.onFrontConnected()
    md.onRspUserLogin({"TradingDay": ready.day}, {}, first, True)
    assert not md.login_status
    md.onRspUserLogin({"TradingDay": ready.day}, {}, md.reqid, True)
    assert md.login_status
    gate.unsubscribe(req)
    md.onFrontDisconnected(1)
    md.onFrontConnected()
    md.onRspUserLogin({"TradingDay": ready.day}, {}, md.reqid, True)
    assert recorder.names().count("subscribeMarketData") == 1
    assert recorder.names().count("unSubscribeMarketData") == 1


def enable_trading(td: SoptTdApi) -> None:
    td.orders_ready = td.trades_ready = True
    td.query_account()
    td.onRspQryTradingAccount(
        dict(
            AccountID=td.userid,
            CurrencyID="CNY",
            Balance=50000,
            Available=50000,
            OptionValue=0,
            FrozenCash=0,
            FrozenMargin=0,
            FrozenCommission=0,
        ),
        {},
        td.reqid,
        True,
    )
    td.next_query = 0
    td.query_position()
    td.onRspQryInvestorPosition({}, {}, td.reqid, True)


def test_submission_guard(ready: SoptTdApi) -> None:
    with pytest.raises(RuntimeError):
        ready.send_order(order_request())
    enable_trading(ready)
    ready.snapshots["accounts"][ready.userid].available = 0
    with pytest.raises(PermissionError):
        ready.send_order(order_request())
    ready.throttle()
    with pytest.raises(RuntimeError):
        ready.throttle()


def test_security_snapshot(ready: SoptTdApi, monkeypatch: pytest.MonkeyPatch) -> None:
    ready.orders_ready = ready.trades_ready = True
    sent = []
    monkeypatch.setattr(
        ready, "reqQrySecInvestorPosition", lambda data, i: sent.append((data, i)) or 0
    )
    ready.synchronize("securities")
    ready.poll()
    assert sent == [(ready.identity(), ready.reqid)]
    row = dict(
        ready.identity(),
        ExchangeID="SSE",
        UnderlyingInstrID="510050",
        Position=100,
        TotalFrozen=10,
    )
    ready.onRspQrySecInvestorPosition(row, {}, ready.reqid, False)
    assert "securities" not in ready.updated
    ready.onRspQrySecInvestorPosition({}, {}, ready.reqid, True)
    ready.check_security("securities", "SSE", "510050", 90)
    with pytest.raises(PermissionError):
        ready.check_security("securities", "SSE", "510050", 91)


def test_lock_correlation(ready: SoptTdApi, monkeypatch: pytest.MonkeyPatch) -> None:
    from time import monotonic

    enable_trading(ready)
    c = ready.gateway.contracts["10004829"]
    from vnpy.trader.constant import OptionType

    c.option_type = OptionType.CALL
    symbol = c.option_portfolio.removesuffix("_O")
    ready.snapshots["securities"] = {
        ("SSE", symbol): dict(Position=100, TotalFrozen=10)
    }
    ready.updated["securities"] = monotonic()
    sent = {}
    monkeypatch.setattr(ready, "reqLockInsert", lambda data, i: sent.update(data))
    with pytest.raises(PermissionError):
        ready.submit("lock", Exchange.SSE, symbol, 91)
    i = ready.submit("lock", Exchange.SSE, symbol, 90)
    ready.onRspLockInsert(sent, {"ErrorID": 1}, i + 1, True)
    assert ready.action["status"] == "uncertain"
    ready.onRtnLock(
        dict(sent, FrontID=1, SessionID=2, TradingDay=ready.day, LockStatus="b")
    )
    assert ready.action["status"] == "confirmed"


def test_exercise_query_and_withdraw(
    ready: SoptTdApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    from time import monotonic

    enable_trading(ready)
    c = ready.gateway.contracts["10004829"]
    ready.next_query = 0
    monkeypatch.setattr(ready, "reqQryExecOrder", lambda *_: 0)
    ready.synchronize("exercises")
    ready.poll()
    row = dict(
        **ready.identity(),
        TradingDay=ready.day,
        InstrumentID=c.symbol,
        ExchangeID="SSE",
        ExecOrderRef="9",
        FrontID=1,
        SessionID=2,
        Volume=1,
        ExecResult="n",
        OrderSubmitStatus="3",
        ExecOrderSysID="X",
    )
    ready.onRspQryExecOrder(row, {}, ready.reqid, False)
    assert "exercises" not in ready.updated
    ready.onRspQryExecOrder({}, {}, ready.reqid, True)
    assert ready.updated["exercises"] <= monotonic()
    sent = {}
    monkeypatch.setattr(ready, "reqExecOrderAction", lambda req, i: sent.update(req))
    ready.submit("withdraw", Exchange.SSE, c.symbol, 1, "1_2_9")
    assert sent["ExecOrderSysID"] == "X"
    ready.onRtnExecOrder(dict(row, ExecOrderRef="8", ExecResult="c"))
    assert ready.action["status"] == "uncertain"
    ready.onRtnExecOrder(dict(row, ExecResult="c"))
    assert ready.action["status"] == "withdrawn"


def test_mixed_holdings(ready: SoptTdApi, recorder: CallRecorder) -> None:
    enable_trading(ready)
    ready.next_query = 0
    ready.query_position()
    ready.onRspQryInvestorPosition(
        position_data(PosiDirection="3", HedgeFlag="4", LongFrozen=3), {}, ready.reqid, False
    )
    ready.onRspQryInvestorPosition(
        position_data(PosiDirection="3", Position=1), {}, ready.reqid, True
    )
    req = order_request()
    req.offset = Offset.CLOSE
    with pytest.raises(PermissionError):
        ready.send_order(req)
    ready.gateway.send_covered(req)
    assert recorder.calls[-1][1]["CombHedgeFlag"] == "4"
    with pytest.raises(RuntimeError):
        ready.require_ready()


def test_stale_batch(ready: SoptTdApi) -> None:
    from time import monotonic

    enable_trading(ready)
    ready.next_query = 0
    ready.query_position()
    ready.updated.clear()
    ready.invalidated = monotonic()
    ready.onRspQryInvestorPosition({}, {}, ready.reqid, True)
    with pytest.raises(RuntimeError):
        ready.fresh("positions")


@pytest.mark.parametrize("put", [False, True])
def test_exercise_resources(
    ready: SoptTdApi, monkeypatch: pytest.MonkeyPatch, put: bool
) -> None:
    from time import monotonic
    from vnpy.trader.constant import OptionType

    enable_trading(ready)
    c = ready.gateway.contracts["10004829"]
    now = datetime.now(CHINA_TZ)
    ready.day = now.strftime("%Y%m%d")
    c.option_expiry = now
    c.option_type = OptionType.PUT if put else OptionType.CALL
    ready.rules = {"SSE": dict(windows=[("00:00:00", "24:00:00")], fee=1)}
    ready.next_query = 0
    ready.query_position()
    ready.onRspQryInvestorPosition(position_data(), {}, ready.reqid, True)
    sent = {}
    monkeypatch.setattr(ready, "reqExecOrderInsert", lambda data, i: sent.update(data))
    ready.updated["securities"] = monotonic()
    ready.snapshots["securities"] = {
        ("SSE", "510050"): dict(Position=10000, TotalFrozen=0)
    }
    with pytest.raises(PermissionError):
        ready.gateway.exercise(Exchange.SSE, c.symbol, 2)
    ready.gateway.exercise(Exchange.SSE, c.symbol, 1)
    assert sent["ExecOrderRef"] == "7" and sent["Volume"] == 1
    ready.onErrRtnExecOrderInsert(sent, {"ErrorID": 22})
    assert ready.action["status"] == "rejected"


@pytest.mark.parametrize("unlock", [False, True])
def test_lock_recovery(ready, monkeypatch, unlock):
    enable_trading(ready)
    gate = ready.gateway
    sent = []
    tokens = []
    for method in ("reqQryLockPosition", "reqQrySecInvestorPosition", "reqQryLock"):
        monkeypatch.setattr(ready, method, lambda *_: 0)
    monkeypatch.setattr(ready, "reqLockInsert", lambda data, _: sent.append(data) or 0)
    table = "locked" if unlock else "securities"
    assert gate.record_snapshot(table)["state"] == "uninitialized"

    def query(name):
        ready.next_query = 0
        gate.query_records(name)
        ready.poll()
        return ready.reqid

    callback = ready.onRspQryLockPosition if unlock else ready.onRspQrySecInvestorPosition
    row = dict(ready.identity(), ExchangeID="SSE", InstrumentID="510050", Volume=100,
               FrozenVolume=10, UnderlyingInstrID="510050", Position=100, TotalFrozen=10)
    old = query(table)
    callback(row, {}, old, False)
    assert gate.record_snapshot(table)["items"] is None
    callback({}, {"ErrorID": 1}, old, True)
    assert gate.record_snapshot(table)["state"] == "failed"
    callback({}, {}, query(table), True)
    assert gate.record_snapshot(table)["items"] == []
    callback(row, {}, query(table), True)
    assert gate.record_snapshot(table)["items"][0]["available"] == 90
    gate.lock_security(Exchange.SSE, "510050", 90, unlock=unlock, before_send=tokens.append)
    token, = tokens
    assert gate.lock_result(token) == "submitted"
    assert gate.record_snapshot(table)["state"] == "invalid"
    ready.onFrontDisconnected(1)
    assert gate.lock_result(token) == "uncertain"
    login(ready)
    ready.onRspQryInstrument(instrument(), {}, ready.reqid, True)
    ready.orders_ready = ready.trades_ready = True
    report = dict(sent[0], FrontID=1, SessionID=2, TradingDay=ready.day, LockStatus="b")
    i = query("locks")
    ready.onRspQryLock(report, {}, i, False)
    assert gate.lock_result(token) == "uncertain"
    ready.onRspQryLock({}, {}, i, True)
    assert gate.lock_result(token) == "confirmed"
    assert gate.record_snapshot("locks")["items"][0]["kind"] == token["kind"]
    assert len(sent) == 1
