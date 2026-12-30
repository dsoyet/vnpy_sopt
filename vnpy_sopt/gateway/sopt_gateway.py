"""实现期权 CTP 交易接口。"""

from collections.abc import Callable
from pathlib import Path
from datetime import datetime
from time import monotonic
from decimal import Decimal
from copy import copy
from functools import wraps
from threading import RLock
from math import isfinite
from typing import Any, cast

from ..api import sopt_constant as sdk
from vnpy.event import EventEngine, Event
from vnpy.trader.constant import (
    Direction,
    Offset,
    Exchange,
    OrderType,
    Product,
    Status,
    OptionType,
)
from vnpy.trader.gateway import BaseGateway
from vnpy.trader.object import (
    TickData,
    OrderData,
    TradeData,
    PositionData,
    AccountData,
    ContractData,
    OrderRequest,
    CancelRequest,
    SubscribeRequest,
)
from vnpy.trader.utility import get_folder_path, ZoneInfo
from vnpy.trader.event import EVENT_TIMER

from ..api import (
    MdApi,
    TdApi,
    THOST_FTDC_OSS_InsertRejected,
    THOST_FTDC_OST_Unknown,
    THOST_FTDC_OST_PartTradedNotQueueing,
    THOST_FTDC_OST_NoTradeNotQueueing,
    THOST_FTDC_OST_NoTradeQueueing,
    THOST_FTDC_OST_PartTradedQueueing,
    THOST_FTDC_OST_AllTraded,
    THOST_FTDC_OST_Canceled,
    THOST_FTDC_D_Buy,
    THOST_FTDC_D_Sell,
    THOST_FTDC_PD_Long,
    THOST_FTDC_PD_Short,
    THOST_FTDC_OPT_LimitPrice,
    THOST_FTDC_OPT_AnyPrice,
    THOST_FTDC_OF_Open,
    THOST_FTDC_OF_Close,
    THOST_FTDC_PC_ETFOption,
    THOST_FTDC_PC_Stock,
    THOST_FTDC_PC_Combination,
    THOST_FTDC_CP_CallOptions,
    THOST_FTDC_CP_PutOptions,
    THOST_FTDC_HF_Speculation,
    THOST_FTDC_CC_Immediately,
    THOST_FTDC_FCC_NotForceClose,
    THOST_FTDC_TC_GFD,
    THOST_FTDC_VC_AV,
    THOST_FTDC_TC_IOC,
    THOST_FTDC_VC_CV,
    THOST_FTDC_AF_Delete,
)


# 委托状态映射
STATUS_SOPT2VT: dict[str, Status] = {
    THOST_FTDC_OST_Unknown: Status.SUBMITTING,
    THOST_FTDC_OST_PartTradedNotQueueing: Status.CANCELLED,
    THOST_FTDC_OST_NoTradeNotQueueing: Status.CANCELLED,
    THOST_FTDC_OST_NoTradeQueueing: Status.NOTTRADED,
    THOST_FTDC_OST_PartTradedQueueing: Status.PARTTRADED,
    THOST_FTDC_OST_AllTraded: Status.ALLTRADED,
    THOST_FTDC_OST_Canceled: Status.CANCELLED,
}

# 多空方向映射
DIRECTION_VT2SOPT: dict[Direction, str] = {
    Direction.LONG: THOST_FTDC_D_Buy,
    Direction.SHORT: THOST_FTDC_D_Sell,
}
DIRECTION_SOPT2VT: dict[str, Direction] = {v: k for k, v in DIRECTION_VT2SOPT.items()}

# 委托类型映射
ORDERTYPE_VT2SOPT: dict[OrderType, tuple] = {
    OrderType.LIMIT: (THOST_FTDC_OPT_LimitPrice, THOST_FTDC_TC_GFD, THOST_FTDC_VC_AV),
    OrderType.MARKET: (THOST_FTDC_OPT_AnyPrice, THOST_FTDC_TC_GFD, THOST_FTDC_VC_AV),
    OrderType.FAK: (THOST_FTDC_OPT_LimitPrice, THOST_FTDC_TC_IOC, THOST_FTDC_VC_AV),
    OrderType.FOK: (THOST_FTDC_OPT_LimitPrice, THOST_FTDC_TC_IOC, THOST_FTDC_VC_CV),
}
ORDERTYPE_SOPT2VT: dict[tuple, OrderType] = {v: k for k, v in ORDERTYPE_VT2SOPT.items()}

# 开平方向映射
OFFSET_VT2SOPT: dict[Offset, str] = {
    Offset.OPEN: THOST_FTDC_OF_Open,
    Offset.CLOSE: THOST_FTDC_OF_Close,
}
OFFSET_SOPT2VT: dict[str, Offset] = {v: k for k, v in OFFSET_VT2SOPT.items()}

# 交易所映射
EXCHANGE_SOPT2VT: dict[str, Exchange] = {"SZSE": Exchange.SZSE, "SSE": Exchange.SSE}

# 产品类型映射
PRODUCT_SOPT2VT: dict[str, Product] = {
    THOST_FTDC_PC_Stock: Product.EQUITY,
    THOST_FTDC_PC_ETFOption: Product.OPTION,
    THOST_FTDC_PC_Combination: Product.SPREAD,
}

# 期权类型映射
OPTIONTYPE_SOPT2VT: dict[str, OptionType] = {
    THOST_FTDC_CP_CallOptions: OptionType.CALL,
    THOST_FTDC_CP_PutOptions: OptionType.PUT,
}

# 交易状态映射
ACTIVE_SOPT2VT: dict[str, bool] = {
    "0": False,  # 开盘前
    "1": False,  # 非交易
    "2": True,  # 连续交易
    "3": True,  # 集合竞价报单
    "4": False,  # 集合竞价价格平衡
    "5": False,  # 集合竞价撮合
    "6": False,  # 收盘
    "7": False,  # 集合竞价
    "8": False,  # 休市
    "9": False,  # 波动性中断
    "a": False,  # 临时停牌
    "b": False,  # 收盘集合竞价
    "c": False,  # 可恢复交易的熔断
    "d": False,  # 不可恢复交易的熔断
    "e": False,  # 盘后交易
}

# 其他常量
CHINA_TZ: ZoneInfo = ZoneInfo("Asia/Shanghai")  # 中国时区


def serialized(method: Callable) -> Callable:
    """Serialize native callbacks with timer and order requests."""

    @wraps(method)
    def call(self: "SoptTdApi", *args: Any, **kwargs: Any) -> Any:
        with self.lock:
            return method(self, *args, **kwargs)

    return call


def number(value: float) -> float:
    if type(value) not in (int, float) or not isfinite(value) or abs(value) >= 1e30:
        raise ValueError("INVALID_SOPT_NUMBER")
    return value


def quantity(value: int) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("INVALID_SOPT_QUANTITY")
    return value


class SoptGateway(BaseGateway):
    """
    VeighNa用于对接期权CTP柜台的交易接口。
    """

    default_name: str = "SOPT"

    default_setting: dict[str, str | int | float | bool] = {
        "用户名": "",
        "密码": "",
        "经纪商代码": "",
        "交易服务器": "",
        "行情服务器": "",
        "产品名称": "",
        "授权编码": "",
    }

    exchanges: list[Exchange] = list(EXCHANGE_SOPT2VT.values())

    def __init__(self, event_engine: EventEngine, gateway_name: str) -> None:
        """构造函数"""
        super().__init__(event_engine, gateway_name)

        self.td_api: SoptTdApi = SoptTdApi(self)
        self.md_api: SoptMdApi = SoptMdApi(self)

        self.on_records: Callable = lambda table, snapshot: None
        self.closed = False
        self.trading_day: str | None = None
        self.contracts: dict[str, ContractData] = {}
        self.observe_state: Callable = lambda **values: None
        self.on_connection_lost: Callable = lambda: None
        self.begin_snapshot: Callable = lambda table: (
            lambda emit: bool(emit and not emit())
        )

    @property
    def account(self) -> str:
        return self.td_api.userid if self.td_api.login_status else ""

    @staticmethod
    def validate_order(req: OrderRequest, contract: ContractData) -> None:
        extra = contract.extra or {}
        if (
            req.vt_symbol != contract.vt_symbol
            or contract.product != Product.OPTION
            or req.exchange not in EXCHANGE_SOPT2VT.values()
            or req.type != OrderType.LIMIT
            or req.offset not in OFFSET_VT2SOPT
            or req.direction not in DIRECTION_VT2SOPT
            or not extra.get("trading_active")
        ):
            raise ValueError("UNSUPPORTED_SOPT_ORDER")
        price, volume = Decimal(str(req.price)), Decimal(str(req.volume))
        unit = extra["buy_unit" if req.direction == Direction.LONG else "sell_unit"]
        if (
            not price.is_finite()
            or price <= 0
            or price % Decimal(str(contract.pricetick))
        ):
            raise ValueError("INVALID_PRICE_TICK")
        if (
            not volume.is_finite()
            or volume % unit
            or volume < contract.min_volume
            or (contract.max_volume and volume > contract.max_volume)
            or volume > 2147483647
        ):
            raise ValueError("INVALID_VOLUME")

    @staticmethod
    def check_funds(
        req: OrderRequest, contract: ContractData, available: float
    ) -> None:
        funds = Decimal(str(number(available)))
        if req.direction == Direction.LONG:
            if funds < Decimal(str(req.price)) * Decimal(str(req.volume)) * Decimal(
                str(contract.size)
            ):
                raise PermissionError("INSUFFICIENT_PREMIUM")
        elif req.offset == Offset.OPEN and funds <= 0:
            raise PermissionError("NO_FRESH_AVAILABLE_FUNDS")

    def connect(self, setting: dict) -> None:
        """连接交易接口"""
        userid: str = setting["用户名"]
        password: str = setting["密码"]
        brokerid: str = setting["经纪商代码"]
        td_address: str = setting["交易服务器"]
        md_address: str = setting["行情服务器"]
        appid: str = setting["产品名称"]
        auth_code: str = setting["授权编码"]

        if self.closed or self.td_api.connect_status:
            raise RuntimeError("SOPT_ALREADY_STARTED")
        # Native fields are fixed-size NUL-terminated strings.
        for value, limit in (
            (userid, 12),
            (password, 40),
            (brokerid, 10),
            (appid, 32),
            (auth_code, 16),
        ):
            if not value or "\0" in value or len(value.encode()) > limit:
                raise ValueError("INVALID_SOPT_SETTING")
        if not td_address.startswith("tcp://"):
            td_address = "tcp://" + td_address
        if not md_address.startswith("tcp://"):
            md_address = "tcp://" + md_address

        self.td_api.connect(td_address, userid, password, brokerid, auth_code, appid)
        self.md_api.connect(md_address, userid, password, brokerid)

        self.init_query()

    def subscribe(self, req: SubscribeRequest) -> None:
        """订阅行情"""
        self.md_api.subscribe(req)

    def send_order(
        self, req: OrderRequest, *, before_send: Callable | None = None
    ) -> str:
        """委托下单"""
        return cast(str, self.td_api.send_order(req, before_send=before_send))

    def cancel_order(self, req: CancelRequest) -> None:
        """委托撤单"""
        self.td_api.cancel_order(req)

    def unsubscribe(self, req: SubscribeRequest) -> None:
        md = self.md_api
        if req.symbol in md.subscribed:
            md.subscribed.discard(req.symbol)
            if md.login_status and not self.closed:
                md.unSubscribeMarketData(req.symbol)

    def query_records(self, *tables: str) -> None:
        self.td_api.synchronize(*tables)

    def record_snapshot(self, table: str) -> dict:
        return self.td_api.record_snapshot(table)

    def lock_result(self, token: dict) -> str:
        return self.td_api.lock_result(token)

    def lock_security(
        self,
        exchange: Exchange,
        symbol: str,
        volume: int,
        *,
        unlock: bool = False,
        before_send: Callable | None = None,
    ) -> int:
        return self.td_api.submit(
            "unlock" if unlock else "lock",
            exchange,
            symbol,
            volume,
            before_send=before_send,
        )

    def exercise(self, exchange: Exchange, symbol: str, volume: int) -> int:
        return self.td_api.submit("exercise", exchange, symbol, volume)

    def withdraw_exercise(
        self, exchange: Exchange, symbol: str, volume: int, original: str
    ) -> int:
        return self.td_api.submit("withdraw", exchange, symbol, volume, original)

    def send_covered(
        self, req: OrderRequest, *, before_send: Callable | None = None
    ) -> str:
        return self.td_api.send_order(req, covered=True, before_send=before_send)

    def active_orders(self) -> list[OrderData]:
        with self.td_api.lock:
            return [order for order in self.td_api.orders.values() if order.is_active()]

    def reported_order(self, key: str) -> OrderData | None:
        with self.td_api.lock:
            return self.td_api.orders.get(self.td_api.references.get(key, key))

    def cancel_rejected(self, reference: str) -> bool:
        return reference in self.td_api.rejected_cancels

    def query_account(self) -> None:
        """查询资金"""
        self.td_api.query_account()

    def query_position(self) -> None:
        """查询持仓"""
        self.td_api.query_position()

    def close(self) -> None:
        """关闭接口"""
        if self.closed:
            return
        self.closed = True
        self.event_engine.unregister(EVENT_TIMER, self.process_timer_event)
        try:
            self.td_api.close()
        finally:
            self.md_api.close()

    def write_error(self, msg: str, error: dict) -> None:
        """输出错误信息日志"""
        self.write_log(f"{msg} (code {error.get('ErrorID', 'unknown')})")

    def process_timer_event(self, event: Event) -> None:
        """定时事件处理"""
        if self.closed:
            return
        self.td_api.poll()

    def init_query(self) -> None:
        self.event_engine.register(EVENT_TIMER, self.process_timer_event)


class SoptMdApi(MdApi):
    """对接期权 CTP 柜台的行情接口。"""

    def __init__(self, gateway: SoptGateway) -> None:
        """构造函数"""
        super().__init__()

        self.gateway: SoptGateway = gateway
        self.gateway_name: str = gateway.gateway_name

        self.reqid: int = 0
        self.login_pending = False

        self.connect_status: bool = False
        self.login_status: bool = False
        self.subscribed: set = set()

        self.userid: str = ""
        self.password: str = ""
        self.brokerid: str = ""

    def onFrontConnected(self) -> None:
        """服务器连接成功回报"""
        if not self.gateway.closed:
            self.login_status = False
            self.login()

    def onFrontDisconnected(self, reason: int) -> None:
        self.login_pending = False
        self.reqid += 1
        self.login_status = False
        self.gateway.observe_state(market_data_connected=False)

    def onRspUserLogin(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        # Some MD fronts return zero instead of echoing the login request ID.
        if (
            self.gateway.closed
            or not self.login_pending
            or not last
            or reqid not in (0, self.reqid)
        ):
            return
        self.login_pending = False
        self.reqid += 1
        self.login_status = (
            bool(data)
            and not error.get("ErrorID")
            and (not data.get("UserID") or data["UserID"] == self.userid)
            and (not data.get("BrokerID") or data["BrokerID"] == self.brokerid)
        )
        self.gateway.observe_state(market_data_connected=self.login_status)
        if self.login_status:
            for symbol in tuple(self.subscribed):
                self.subscribeMarketData(symbol)
        else:
            self.gateway.write_error("Market login failed", error)

    def onRspError(self, error: dict, reqid: int, last: bool) -> None:
        """请求报错回报"""
        if self.login_pending and reqid == self.reqid:
            self.login_pending = False
            self.reqid += 1
            self.login_status = False
            self.gateway.observe_state(market_data_connected=False)
        self.gateway.write_error("Market request failed", error)

    def onRspSubMarketData(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        """订阅行情回报"""
        if not error or not error["ErrorID"]:
            return

        self.gateway.write_error("Subscription failed", error)

    def onRtnDepthMarketData(self, data: dict) -> None:
        """行情数据推送"""
        # 过滤没有时间戳的异常行情数据
        if (
            not self.login_status
            or self.gateway.closed
            or not data.get("UpdateTime")
            or data.get("TradingDay") != self.gateway.trading_day
        ):
            return

        symbol: str = data.get("InstrumentID", "")
        contract: ContractData | None = self.gateway.contracts.get(symbol, None)
        if not contract:
            return

        if data.get("ExchangeID") and data["ExchangeID"] != contract.exchange.value:
            return
        try:
            dt = datetime.strptime(
                f"{data['TradingDay']} {data['UpdateTime']}", "%Y%m%d %H:%M:%S"
            )
            dt = dt.replace(tzinfo=CHINA_TZ, microsecond=data["UpdateMillisec"] * 1000)
        except (KeyError, TypeError, ValueError):
            return
        data = {
            k: 0 if isinstance(v, float) and (not isfinite(v) or abs(v) >= 1e30) else v
            for k, v in data.items()
        }

        tick: TickData = TickData(
            symbol=symbol,
            exchange=contract.exchange,
            datetime=dt,
            name=contract.name,
            volume=data["Volume"],
            turnover=data["Turnover"],
            open_interest=data["OpenInterest"],
            last_price=data["LastPrice"],
            limit_up=data["UpperLimitPrice"],
            limit_down=data["LowerLimitPrice"],
            open_price=data["OpenPrice"],
            high_price=data["HighestPrice"],
            low_price=data["LowestPrice"],
            pre_close=data["PreClosePrice"],
            bid_price_1=data["BidPrice1"],
            ask_price_1=data["AskPrice1"],
            bid_volume_1=data["BidVolume1"],
            ask_volume_1=data["AskVolume1"],
            gateway_name=self.gateway_name,
        )

        contract_extra: dict[str, bool] = cast(dict[str, bool], contract.extra)
        tick.extra = {
            "trading_active": contract_extra["trading_active"],
            "market_closed": data["ClosePrice"] > 0,
        }

        tick.bid_price_2 = data["BidPrice2"]
        tick.bid_price_3 = data["BidPrice3"]
        tick.bid_price_4 = data["BidPrice4"]
        tick.bid_price_5 = data["BidPrice5"]

        tick.ask_price_2 = data["AskPrice2"]
        tick.ask_price_3 = data["AskPrice3"]
        tick.ask_price_4 = data["AskPrice4"]
        tick.ask_price_5 = data["AskPrice5"]

        tick.bid_volume_2 = data["BidVolume2"]
        tick.bid_volume_3 = data["BidVolume3"]
        tick.bid_volume_4 = data["BidVolume4"]
        tick.bid_volume_5 = data["BidVolume5"]

        tick.ask_volume_2 = data["AskVolume2"]
        tick.ask_volume_3 = data["AskVolume3"]
        tick.ask_volume_4 = data["AskVolume4"]
        tick.ask_volume_5 = data["AskVolume5"]

        self.gateway.on_tick(tick)

    def connect(self, address: str, userid: str, password: str, brokerid: str) -> None:
        """连接服务器"""
        self.userid = userid
        self.password = password
        self.brokerid = brokerid

        # 禁止重复发起连接，会导致异常崩溃
        if not self.connect_status:
            path: Path = get_folder_path(self.gateway_name.lower())
            self.createFtdcMdApi((str(path) + "\\Md").encode("GBK"))

            self.registerFront(address)
            self.init()

            self.connect_status = True

    def login(self) -> None:
        """用户登录"""
        req: dict = {
            "UserID": self.userid,
            "Password": self.password,
            "BrokerID": self.brokerid,
        }

        self.reqid += 1
        self.login_pending = not self.reqUserLogin(req, self.reqid)
        if not self.login_pending:
            self.reqid += 1
            self.gateway.observe_state(market_data_connected=False)

    def subscribe(self, req: SubscribeRequest) -> None:
        """订阅行情"""
        if self.gateway.closed or req.exchange not in self.gateway.exchanges:
            return
        if req.symbol not in self.subscribed:
            self.subscribed.add(req.symbol)
            if self.login_status:
                self.subscribeMarketData(req.symbol)

    def close(self) -> None:
        """关闭连接"""
        self.login_pending = False
        if self.connect_status:
            self.connect_status = self.login_status = False
            self.exit()


class SoptTdApi(TdApi):
    """对接期权 CTP 柜台的交易接口。"""

    def __init__(self, gateway: SoptGateway) -> None:
        """构造函数"""
        super().__init__()

        self.gateway: SoptGateway = gateway
        self.gateway_name: str = gateway.gateway_name

        self.reqid: int = 0
        self.order_ref: int = 0

        self.connect_status: bool = False
        self.login_status: bool = False
        self.lock = RLock()
        self.snapshots: dict[str, dict] = {}
        self.updated: dict[str, float] = {}
        self.invalidated = self.started = 0.0
        self.query_interval = 1.0
        self.trade_interval = 1.0
        self.max_age = 20.0
        self.next_trade = 0.0
        self.action: dict = {}
        self.fills: dict = {}
        self.uncertain: set[str] = set()
        self.rules: dict = {}
        self.refresh: list[str] = []
        self.completed: dict[str, str] = {}
        self.failed: set[str] = set()
        self.lock_ops: dict[str, dict] = {}
        self.lock_deadline = 0.0
        self.require_md = False
        self.failure = ""
        self.contract_inited: bool = False

        self.userid: str = ""
        self.password: str = ""
        self.brokerid: str = ""
        self.auth_code: str = ""
        self.appid: str = ""

        self.frontid: int = 0
        self.sessionid: int = 0

        self.order_data: list[dict] = []
        self.trade_data: list[dict] = []
        self.sysid_orderid_map: dict[tuple[str, str], str] = {}
        self.submissions: dict[str, tuple[int, OrderData]] = {}
        self.orders: dict[str, OrderData] = {}
        self.cancels: dict[int, str] = {}
        self.rejected_cancels: set[str] = set()
        self.references: dict[str, str] = {}
        self.trades: set[str] = set()
        self.orders_ready = self.trades_ready = False
        self.newer_orders: set[str] = set()
        self.day = ""
        self.online = self.settled = False
        self.pending = ""
        self.pending_id = 0
        self.deadline = 0.0
        self.next_query = 0.0
        self.rows: dict = {}
        self.publish: Callable | None = None

    def invalidate(self) -> None:
        self.failed.clear()
        for op in self.lock_ops.values():
            if op["status"] == "submitted":
                op["status"] = "uncertain"
        self.snapshots.clear()
        self.updated.clear()
        self.invalidated = monotonic()
        self.fills.clear()
        self.refresh.clear()
        if self.action and self.action["status"] in ("uncertain", "submitted"):
            self.action["status"] = "uncertain"
        self.online = self.login_status = self.settled = self.contract_inited = False
        self.pending = ""
        self.publish = None
        self.rows.clear()
        self.gateway.contracts = {}
        self.gateway.trading_day = None
        self.gateway.observe_state(
            trade_history_state="not_synchronized",
            trade_history_sync_complete=False,
            trade_history_synced_at=None,
            trade_history_trading_day=None,
            contracts_seen=False,
        )
        self.order_data.clear()
        self.trade_data.clear()
        self.orders_ready = self.trades_ready = False
        self.orders.clear()
        self.sysid_orderid_map.clear()
        self.submissions.clear()
        self.cancels.clear()

    @serialized
    def onFrontConnected(self) -> None:
        if self.gateway.closed:
            return
        if self.online:
            self.invalidate()
            self.gateway.on_connection_lost()
        self.online = True
        self.gateway.observe_state(
            network=True, market_data_connected=self.gateway.md_api.login_status
        )
        self.request(
            "auth",
            self.reqAuthenticate,
            dict(
                UserID=self.userid,
                BrokerID=self.brokerid,
                AuthCode=self.auth_code,
                AppID=self.appid,
            ),
        )

    @serialized
    def onFrontDisconnected(self, reason: int) -> None:
        self.invalidate()
        self.gateway.on_connection_lost()

    def request(self, stage: str, send: Callable, payload: dict) -> None:
        self.reqid += 1
        if stage == "orders":
            self.newer_orders.clear()
        self.started = monotonic()
        self.pending_id = self.reqid
        self.pending = stage
        self.deadline = monotonic() + 30
        self.rows = {}
        if stage in ("accounts", "positions"):
            self.publish = self.gateway.begin_snapshot(stage)
        if stage in ("accounts", "positions", "contracts", "orders", "trades"):
            self.next_query = monotonic() + self.query_interval
        try:
            result = send(payload, self.reqid)
        except Exception:
            self.fail()
            return
        if result:
            self.fail()

    def fail(self) -> None:
        stage, self.pending = self.pending, ""
        self.updated.pop(stage, None)
        self.failed.add(stage)
        self.failure = stage
        self.rows.clear()
        if self.publish:
            self.publish(None)
            self.publish = None
        flags: dict = {}
        if stage in ("auth", "login"):
            flags.update(state="AUTHENTICATION_FAILED", authenticated=False)
        elif stage == "accounts":
            flags.update(account_initialized=False)
        elif stage == "positions":
            flags.update(positions_initialized=False)
        code = f"SOPT_{stage.upper()}_FAILED"
        self.gateway.observe_state(error_code=code, **flags)
        self.gateway.write_log(code)

    def current(self, stage: str, reqid: int, error: dict) -> bool:
        if (
            not self.online
            or self.gateway.closed
            or self.pending != stage
            or reqid != self.pending_id
        ):
            return False
        if error.get("ErrorID") or monotonic() >= self.deadline:
            self.fail()
            return False
        return True

    @serialized
    def onRspError(self, error: dict, reqid: int, last: bool) -> None:
        if self.action.get("request") == reqid and self.action.get("status") in (
            "submitted",
            "uncertain",
        ):
            self.action.update(status="uncertain", error=error.get("ErrorID"))
        if self.pending and reqid == self.pending_id:
            self.fail()
        self.gateway.write_error("SOPT request failed", error)

    @serialized
    def onRspAuthenticate(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        if self.current("auth", reqid, error) and last:
            if not data or data.get("UserID") != self.userid or not self.matches(data):
                self.fail()
                return
            self.request(
                "login",
                self.reqUserLogin,
                dict(
                    UserID=self.userid, Password=self.password, BrokerID=self.brokerid
                ),
            )

    @serialized
    def onRspUserLogin(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        if not self.current("login", reqid, error) or not last:
            return
        try:
            day = data["TradingDay"]
            if (
                len(day) != 8
                or data["UserID"] != self.userid
                or data["BrokerID"] != self.brokerid
            ):
                raise ValueError
            datetime.strptime(day, "%Y%m%d")
            self.frontid, self.sessionid = int(data["FrontID"]), int(data["SessionID"])
            ref = int(data.get("MaxOrderRef", "").strip() or "0")
        except (KeyError, ValueError, TypeError, AttributeError):
            self.fail()
            return
        if self.day != day:
            self.completed.clear()
            self.lock_ops.clear()
            self.orders.clear()
            self.trades.clear()
            self.references.clear()
            self.rejected_cancels.clear()
            self.sysid_orderid_map.clear()
            self.order_ref = 0
        self.order_ref = max(self.order_ref, ref)
        self.day = self.gateway.trading_day = day
        self.login_status = True
        self.gateway.observe_state(
            network=True,
            authenticated=True,
            error_code=None,
            market_data_connected=self.gateway.md_api.login_status,
        )
        self.request("settlement", self.reqSettlementInfoConfirm, self.identity())

    def identity(self) -> dict:
        return dict(BrokerID=self.brokerid, InvestorID=self.userid)

    @serialized
    def onRspSettlementInfoConfirm(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        if self.current("settlement", reqid, error) and last:
            if not self.matches(data):
                self.fail()
                return
            self.pending = ""
            self.settled = True
            self.poll()

    @serialized
    def poll(self) -> None:
        if self.lock_deadline and monotonic() >= self.lock_deadline:
            self.lock_deadline = 0.0
            for op in self.lock_ops.values():
                if op["status"] == "submitted":
                    op["status"] = "uncertain"
        if self.pending and monotonic() >= self.deadline:
            self.fail()
        if not self.settled or self.pending or monotonic() < self.next_query:
            return
        if not self.contract_inited:
            self.request("contracts", self.reqQryInstrument, {})
        elif not self.orders_ready:
            self.request("orders", self.reqQryOrder, self.identity())
        elif not self.trades_ready:
            self.request("trades", self.reqQryTrade, self.identity())
        else:
            if not self.refresh:
                self.refresh.extend(self.periodic)
            table = self.refresh.pop(0)
            if table == "accounts":
                self.query_account()
            elif table == "positions":
                self.query_position()
            else:
                self.next_query = monotonic() + self.query_interval
                self.request(table, getattr(self, self.queries[table]), self.identity())

    def onRspQryOrder(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        self.receive("orders", data, error, reqid, last, self.add_order)

    def onRspQryTrade(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        self.receive("trades", data, error, reqid, last, self.add_trade)

    def add_order(self, data: dict) -> None:
        order, sysid = self.parse_order(data)
        self.rows[order.orderid] = (order, sysid)

    def add_trade(self, data: dict) -> None:
        trade = self.parse_trade(data)
        self.rows[trade.tradeid] = trade

    @serialized
    def query_account(self) -> None:
        if self.contract_inited and not self.pending and monotonic() >= self.next_query:
            self.request(
                "accounts",
                self.reqQryTradingAccount,
                dict(**self.identity(), CurrencyID="CNY"),
            )

    @serialized
    def query_position(self) -> None:
        if self.contract_inited and not self.pending and monotonic() >= self.next_query:
            self.request("positions", self.reqQryInvestorPosition, self.identity())

    def matches(self, data: dict) -> bool:
        return all(
            not data.get(k) or data[k] == v
            for k, v in dict(**self.identity(), TradingDay=self.day).items()
        )

    @serialized
    def receive(
        self,
        table: str,
        data: dict,
        error: dict,
        reqid: int,
        last: bool,
        parse: Callable,
    ) -> None:
        if not self.current(table, reqid, error):
            return
        try:
            if data:
                if not self.matches(data):
                    raise ValueError
                parse(data)
            elif not last:
                raise ValueError
            if not last:
                return
            if table == "contracts" and not any(
                c.product == Product.OPTION for c in self.rows.values()
            ):
                raise ValueError
            if not self.rows and table == "accounts":
                raise ValueError
        except (KeyError, TypeError, ValueError, ArithmeticError, AttributeError):
            self.fail()
            return
        if table in self.periodic and self.started < self.invalidated:
            self.fail()
            return
        self.failed.discard(table)
        rows, self.rows = self.rows, {}
        self.pending = ""
        if table in self.queries:
            if table == "locks":
                for row in rows.values():
                    self.resolve_lock(row)
            self.snapshots[table] = rows
            if self.started >= self.invalidated or table == "locks":
                self.updated[table] = self.started
                self.completed[table] = datetime.now(CHINA_TZ).isoformat()
                if table != "exercises":
                    self.gateway.on_records(table, self.record_snapshot(table))
            return
        if table == "orders":
            for order, sysid in rows.values():
                if order.orderid not in self.newer_orders:
                    self.emit_order(order, sysid)
            self.orders_ready = True
            self.gateway.observe_state(orders_initialized=True, error_code=None)
            return
        if table == "trades":
            for trade in rows.values():
                self.emit_trade(trade)
            self.trades_ready = True
            self.gateway.observe_state(
                trades_initialized=True,
                error_code=None,
                trade_history_scope="current_sopt_trading_day; earlier locally_observed_executions",
                trade_history_state="synchronized"
                if self.trades
                else "synchronized_empty",
                trade_history_trading_day=self.day,
                trade_history_sync_complete=True,
                trade_history_synced_at=datetime.now(CHINA_TZ).isoformat(),
            )
            return
        if table == "contracts":
            self.gateway.contracts = rows
            for contract in rows.values():
                self.gateway.on_contract(contract)
            self.contract_inited = True
            self.gateway.observe_state(error_code=None)
            orders, self.order_data = self.order_data, []
            trades, self.trade_data = self.trade_data, []
            for order in orders:
                self.onRtnOrder(order)
            for trade in trades:
                self.onRtnTrade(trade)
            return
        publish, self.publish = self.publish, None
        account = table == "accounts"

        def emit() -> None:
            for row in rows.values():
                if account:
                    self.gateway.on_account(row)
                else:
                    self.gateway.on_position(row)

        if publish and publish(emit):
            self.snapshots[table] = rows
            self.updated[table] = self.started
            self.completed[table] = datetime.now(CHINA_TZ).isoformat()
            flag = "account_initialized" if account else "positions_initialized"
            self.gateway.observe_state(**{flag: True}, error_code=None)

    def onRspQryTradingAccount(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        self.receive("accounts", data, error, reqid, last, self.add_account)

    def add_account(self, data: dict) -> None:
        if (
            self.rows
            or data["AccountID"] != self.userid
            or data.get("CurrencyID") not in ("CNY", "")
        ):
            raise ValueError
        account = AccountData(
            accountid=self.userid,
            balance=number(data["Balance"]),
            frozen=sum(
                number(data[k])
                for k in ("FrozenMargin", "FrozenCash", "FrozenCommission")
            ),
            gateway_name=self.gateway_name,
        )
        account.available = number(data["Available"])
        value = number(data["OptionValue"])
        account.extra = dict(option_value=value, equity=account.balance + value)
        vars(account)["source_currency"] = "CNY"
        self.rows[self.userid] = account

    def onRspQryInvestorPosition(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        self.receive("positions", data, error, reqid, last, self.add_position)

    def add_position(self, data: dict) -> None:
        volume = quantity(data["Position"])
        if not volume:
            return
        contract = self.gateway.contracts[data["InstrumentID"]]
        if data.get("ExchangeID") and data["ExchangeID"] != contract.exchange.value:
            raise ValueError
        side = {
            THOST_FTDC_PD_Long: Direction.LONG,
            THOST_FTDC_PD_Short: Direction.SHORT,
        }[data["PosiDirection"]]
        key = contract.vt_symbol, side
        pos = self.rows.get(key)
        if not pos:
            pos = PositionData(
                symbol=contract.symbol,
                exchange=contract.exchange,
                direction=side,
                gateway_name=self.gateway_name,
            )
            self.rows[key] = pos
        cost = pos.price * pos.volume * contract.size + number(data["PositionCost"])
        pos.volume += volume
        pos.pnl += number(data["PositionProfit"])
        pos.price = cost / (pos.volume * contract.size)
        frozen = quantity(
            data["ShortFrozen" if side == Direction.LONG else "LongFrozen"]
        )
        frozen += sum(
            quantity(data[k]) for k in ("StrikeFrozen", "AbandonFrozen", "CombPosition")
        )
        if pos.extra is None:
            pos.extra = {}
        bucket = pos.extra.setdefault(data["HedgeFlag"], {"volume": 0, "available": 0})
        bucket["volume"] += volume
        bucket["available"] += max(0, volume - frozen)
        holdings = pos.extra.setdefault("holdings", {})
        holding = {
            THOST_FTDC_HF_Speculation: "ordinary",
            sdk.THOST_FTDC_HF_Covered: "covered",
        }.get(data["HedgeFlag"])
        if holding:
            holdings[holding] = bucket
        # Only speculative single legs can close through ordinary orders.
        pos.frozen += (
            min(volume, frozen)
            if data["HedgeFlag"] == THOST_FTDC_HF_Speculation
            else volume
        )

    def onRspQryInstrument(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        self.receive("contracts", data, error, reqid, last, self.add_contract)

    def add_contract(self, data: dict) -> None:
        product: Product | None = PRODUCT_SOPT2VT.get(data["ProductClass"], None)
        if product:
            contract: ContractData = ContractData(
                symbol=data["InstrumentID"],
                exchange=EXCHANGE_SOPT2VT[data["ExchangeID"]],
                name=data["InstrumentName"],
                product=product,
                size=data["VolumeMultiple"],
                pricetick=data["PriceTick"],
                gateway_name=self.gateway_name,
            )
            if (
                not contract.symbol
                or len(contract.symbol.encode()) > 30
                or contract.symbol in self.rows
            ):
                raise ValueError
            contract.extra = {"trading_active": bool(data["IsTrading"])}

            # 期权相关
            if contract.product == Product.OPTION:
                if (
                    not quantity(data["VolumeMultiple"])
                    or number(contract.pricetick) <= 0
                    or not data["UnderlyingInstrID"]
                ):
                    raise ValueError
                contract.min_volume = quantity(data["MinLimitOrderVolume"]) or 1
                contract.max_volume = quantity(data["MaxLimitOrderVolume"])
                if contract.max_volume < contract.min_volume:
                    raise ValueError
                contract.extra.update(
                    buy_unit=quantity(data["MinBuyVolume"]) or 1,
                    sell_unit=quantity(data["MinSellVolume"]) or 1,
                )
                contract.option_portfolio = data["UnderlyingInstrID"] + "_O"
                contract.option_underlying = (
                    data["UnderlyingInstrID"]
                    + "-"
                    + str(data["DeliveryYear"])
                    + str(data["DeliveryMonth"]).rjust(2, "0")
                )
                contract.option_type = OPTIONTYPE_SOPT2VT[data["OptionsType"]]
                contract.option_strike = number(data["StrikePrice"])
                contract.option_expiry = datetime.strptime(data["ExpireDate"], "%Y%m%d")
                contract.option_index = get_option_index(
                    contract.option_strike, data["InstrumentCode"]
                )

            self.rows[contract.symbol] = contract

    @serialized
    def onRspOrderInsert(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        ref = data.get("OrderRef", "")
        pending = self.submissions.get(ref)
        if (
            not pending
            or not self.matches(data)
            or reqid != pending[0]
            or not error.get("ErrorID")
        ):
            return
        _, order = self.submissions.pop(ref)
        order = copy(order)
        order.status = Status.REJECTED
        self.uncertain.discard(order.orderid)
        if (
            self.action.get("kind") in ("order", "covered")
            and self.action.get("id") == order.orderid
        ):
            self.action.update(status="rejected", error=error["ErrorID"])
        self.orders[order.orderid] = order
        self.gateway.on_order(order)
        self.gateway.write_error("Order rejected", error)

    def onErrRtnOrderInsert(self, data: dict, error: dict) -> None:
        self.onRspOrderInsert(data, error, data.get("RequestID"), True)

    @serialized
    def onRspOrderAction(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        if error.get("ErrorID") and self.matches(data) and reqid in self.cancels:
            self.action_error(data, error, reqid, last)
            self.rejected_cancels.add(self.cancels.pop(reqid))
            self.gateway.write_error("Cancel rejected", error)

    def onErrRtnOrderAction(self, data: dict, error: dict) -> None:
        self.onRspOrderAction(data, error, data.get("RequestID"), True)

    @serialized
    def onRtnOrder(self, data: dict) -> None:
        if not self.login_status or not self.matches(data):
            return
        if not self.contract_inited:
            self.order_data.append(data)
            return
        try:
            order, sysid = self.parse_order(data)
        except (KeyError, TypeError, ValueError, AttributeError):
            self.gateway.write_log("Invalid or unsupported order report")
            return
        if self.pending == "orders":
            self.newer_orders.add(order.orderid)
        self.emit_order(order, sysid)

    def parse_order(self, data: dict) -> tuple[OrderData, str]:
        contract = self.gateway.contracts[data["InstrumentID"]]
        if data["ExchangeID"] != contract.exchange.value:
            raise ValueError
        ref = data["OrderRef"]
        oid = f"{data['FrontID']}_{data['SessionID']}_{ref}"
        rejected = data.get("OrderSubmitStatus") == THOST_FTDC_OSS_InsertRejected
        status = Status.REJECTED if rejected else STATUS_SOPT2VT[data["OrderStatus"]]
        prev = self.orders.get(oid)
        dt = None
        if data.get("InsertTime"):
            dt = datetime.strptime(
                f"{data['InsertDate'] or self.day} {data['InsertTime']}",
                "%Y%m%d %H:%M:%S",
            ).replace(tzinfo=CHINA_TZ)
        order = OrderData(
            symbol=contract.symbol,
            exchange=contract.exchange,
            orderid=oid,
            type=ORDERTYPE_SOPT2VT[
                data["OrderPriceType"],
                data["TimeCondition"],
                data["VolumeCondition"],
            ],
            direction=DIRECTION_SOPT2VT[data["Direction"]],
            offset=OFFSET_SOPT2VT[data["CombOffsetFlag"]],
            price=number(data["LimitPrice"]),
            volume=quantity(data["VolumeTotalOriginal"]),
            traded=quantity(data["VolumeTraded"]),
            status=status,
            datetime=dt,
            gateway_name=self.gateway_name,
            reference=prev.reference if prev else "",
        )
        sysid = data["OrderSysID"].strip()
        if (
            not ref
            or len(ref.encode()) > 12
            or "_" in ref
            or not order.volume
            or order.traded > order.volume
            or (data.get("InsertDate") and data["InsertDate"] != self.day)
        ):
            raise ValueError
        vars(order)["trading_day"] = self.day
        order.extra = {"hedge": data.get("CombHedgeFlag", "")}
        return order, sysid

    def emit_order(self, order: OrderData, sysid: str) -> None:
        oid = order.orderid
        prev = self.orders.get(oid)
        if prev and (
            not prev.is_active()
            or prev.traded > order.traded
            or order.status == Status.SUBMITTING
            and prev.status != Status.SUBMITTING
        ):
            return
        if order.status != Status.SUBMITTING and oid.startswith(
            f"{self.frontid}_{self.sessionid}_"
        ):
            self.submissions.pop(oid.split("_", 2)[2], None)
        if order.status != Status.SUBMITTING:
            self.uncertain.discard(oid)
        if (
            self.action.get("kind") in ("order", "covered", "cancel")
            and self.action.get("id") == oid
            and order.status != Status.SUBMITTING
        ):
            if self.action["kind"] != "cancel" or order.status == Status.CANCELLED:
                self.action.update(status=order.status.name.lower())
            self.updated.clear()
            self.invalidated = monotonic()
        self.orders[oid] = order
        self.gateway.on_order(order)
        if sysid:
            self.sysid_orderid_map[order.exchange.value, sysid] = oid
            waiting, self.trade_data = self.trade_data, []
            for trade in waiting:
                self.onRtnTrade(trade)

    @serialized
    def onRtnTrade(self, data: dict) -> None:
        if not self.login_status or not self.matches(data):
            return
        try:
            key = data["ExchangeID"], data["OrderSysID"].strip()
            if key not in self.sysid_orderid_map:
                if key[1]:
                    self.trade_data.append(data)
                return
            trade = self.parse_trade(data)
        except (KeyError, TypeError, ValueError, AttributeError):
            self.gateway.write_log("Invalid or unsupported trade report")
            return
        self.emit_trade(trade)

    def parse_trade(self, data: dict) -> TradeData:
        exchange = data["ExchangeID"]
        sysid = data["OrderSysID"].strip()
        tid = data["TradeID"].strip()
        if not tid or not sysid or data["TradeDate"] != self.day:
            raise ValueError
        tid = f"{exchange}_{tid}"
        oid = self.sysid_orderid_map[exchange, sysid]
        order = self.orders[oid]
        if data["InstrumentID"] != order.symbol:
            raise ValueError
        dt = datetime.strptime(
            f"{self.day} {data['TradeTime']}", "%Y%m%d %H:%M:%S"
        ).replace(tzinfo=CHINA_TZ)
        trade = TradeData(
            symbol=order.symbol,
            exchange=order.exchange,
            orderid=oid,
            tradeid=tid,
            direction=DIRECTION_SOPT2VT[data["Direction"]],
            offset=OFFSET_SOPT2VT[data["OffsetFlag"]],
            price=number(data["Price"]),
            volume=quantity(data["Volume"]),
            datetime=dt,
            gateway_name=self.gateway_name,
        )
        if (
            not trade.volume
            or trade.direction != order.direction
            or trade.offset != order.offset
        ):
            raise ValueError
        hedge = data.get("HedgeFlag", "")
        expected = (order.extra or {}).get("hedge")
        if expected and hedge and expected != hedge:
            raise ValueError("INCONSISTENT_HEDGE")
        trade.extra = {"hedge": hedge or expected}
        vars(trade)["trading_day"] = self.day
        return trade

    def emit_trade(self, trade: TradeData) -> None:
        if trade.tradeid not in self.trades:
            self.trades.add(trade.tradeid)
            self.fills[trade.tradeid] = trade
            self.updated.clear()
            self.invalidated = monotonic()
            self.gateway.on_trade(trade)
            if self.trades_ready and len(self.trades) == 1:
                self.gateway.observe_state(trade_history_state="synchronized")

    def onRtnInstrumentStatus(self, data: dict) -> None:
        """合约交易状态推送"""
        symbol: str = data.get("InstrumentID", "")
        contract: ContractData | None = self.gateway.contracts.get(symbol, None)
        if not contract:
            return

        trading_active: bool = ACTIVE_SOPT2VT.get(data["InstrumentStatus"], False)
        contract_extra: dict[str, bool] = cast(dict[str, bool], contract.extra)
        contract_extra["trading_active"] = trading_active

    def connect(
        self,
        address: str,
        userid: str,
        password: str,
        brokerid: str,
        auth_code: str,
        appid: str,
    ) -> None:
        """连接服务器"""
        self.userid = userid
        self.password = password
        self.brokerid = brokerid
        self.auth_code = auth_code
        self.appid = appid

        if not self.connect_status:
            path: Path = get_folder_path(self.gateway_name.lower())
            self.createFtdcTraderApi((str(path) + "\\Td").encode("GBK"))

            self.subscribePrivateTopic(0)
            self.subscribePublicTopic(0)

            self.registerFront(address)
            self.init()

            self.connect_status = True

    periodic = ("accounts", "positions", "securities", "locked", "locks")
    queries = {
        "locked": "reqQryLockPosition",
        "locks": "reqQryLock",
        "securities": "reqQrySecInvestorPosition",
        "exercises": "reqQryExecOrder",
    }

    @serialized
    def synchronize(self, *tables: str) -> None:
        if not self.trades_ready:
            raise RuntimeError("SYNC_NOT_READY")
        for table in tables:
            if table not in ("accounts", "positions") and table not in self.queries:
                raise ValueError(table)
        self.failure = ""
        for table in tables:
            self.updated.pop(table, None)
        self.refresh = list(dict.fromkeys((*tables, *self.refresh)))

    def add_record(self, data: dict) -> None:
        market = EXCHANGE_SOPT2VT[data["ExchangeID"]].value
        symbol = data[
            "UnderlyingInstrID" if self.pending == "securities" else "InstrumentID"
        ]
        if not symbol or any(data[k] != v for k, v in self.identity().items()):
            raise ValueError
        if self.pending in ("locks", "exercises"):
            ref = data["LockRef" if self.pending == "locks" else "ExecOrderRef"]
            if not ref or data["TradingDay"] != self.day:
                raise ValueError
            key = f"{data['FrontID']}_{data['SessionID']}_{ref}"
        else:
            key = (market, symbol)
            for name in (
                ("Position", "TotalFrozen")
                if self.pending == "securities"
                else ("Volume", "FrozenVolume")
            ):
                quantity(data[name])
        if key in self.rows:
            raise ValueError
        self.rows[key] = self.lock_row(data) if self.pending == "locks" else data.copy()

    @serialized
    def record_snapshot(self, table: str) -> dict:
        if table not in self.periodic or table == "accounts":
            raise ValueError(table)
        state = "invalid" if table in self.completed else "uninitialized"
        if table in self.failed:
            state = "failed"
        elif table in self.updated:
            state = (
                "live"
                if monotonic() - self.updated[table] <= self.max_age
                else "invalid"
            )
        result = dict(
            state=state,
            trading_day=self.gateway.trading_day,
            completed_at=self.completed.get(table),
            pending=self.pending == table,
            valid=state == "live",
            items=None,
        )
        if state != "live":
            return result
        items = []
        for key, row in self.snapshots[table].items():
            if table == "locks":
                items.append(row.copy())
            elif table == "positions":
                items.extend(
                    dict(
                        vt_symbol=row.vt_symbol,
                        direction=row.direction.name,
                        holding=holding,
                        **values,
                    )
                    for holding, values in row.extra["holdings"].items()
                )
            else:
                volume, frozen = (
                    (row["Position"], row["TotalFrozen"])
                    if table == "securities"
                    else (row["Volume"], row["FrozenVolume"])
                )
                items.append(
                    dict(
                        vt_symbol=".".join(reversed(key)),
                        volume=volume,
                        frozen=frozen,
                        available=max(0, volume - frozen),
                    )
                )
        return dict(result, items=items)

    def lock_row(self, data: dict) -> dict:
        kind = {sdk.THOST_FTDC_LCKT_Lock: "lock", sdk.THOST_FTDC_LCKT_Unlock: "unlock"}[
            data["LockType"]
        ]
        if (
            not data["LockRef"]
            or not quantity(data["Volume"])
            or not data["InstrumentID"]
        ):
            raise ValueError
        status = {"a": "submitted", "b": "confirmed", "c": "rejected"}.get(
            data["LockStatus"], "uncertain"
        )
        if data.get("OrderSubmitStatus") == sdk.THOST_FTDC_OSS_InsertRejected:
            status = "rejected"
        return dict(
            id=f"{data['FrontID']}_{data['SessionID']}_{data['LockRef']}",
            trading_day=data["TradingDay"],
            kind=kind,
            market=data["ExchangeID"],
            symbol=data["InstrumentID"],
            volume=data["Volume"],
            status=status,
        )

    def token(self, op: dict) -> dict:
        return {
            "investor": self.userid,
            "broker": self.brokerid,
            **{
                k: op[k]
                for k in ("id", "trading_day", "kind", "market", "symbol", "volume")
            },
        }

    def resolve_lock(self, row: dict) -> None:
        op = self.lock_ops.get(row["id"])
        if (
            not op
            or self.token(op) != self.token(row)
            or op["status"] in ("confirmed", "rejected")
        ):
            return
        if row["status"] in ("confirmed", "rejected"):
            self.uncertain.discard(op["kind"] + ":" + op["id"])
            self.updated.clear()
            self.invalidated = monotonic()
        if row["status"] != "submitted" or monotonic() < self.lock_deadline:
            op["status"] = row["status"]

    @serialized
    def lock_result(self, token: dict) -> str:
        if token["trading_day"] != self.day or not self.login_status:
            return "uncertain"
        op = self.lock_ops.get(token["id"])
        if op and self.token(op) == token:
            return op["status"]
        if (
            "locks" in self.updated
            and monotonic() - self.updated["locks"] <= self.max_age
        ):
            row = self.snapshots["locks"].get(token["id"])
            if (
                row
                and self.token(row) == token
                and row["status"] in ("confirmed", "rejected")
            ):
                return row["status"]
        return "uncertain"

    def onRspQryLockPosition(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        self.receive("locked", data, error, reqid, last, self.add_record)

    def onRspQryLock(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        self.receive("locks", data, error, reqid, last, self.add_record)

    def onRspQrySecInvestorPosition(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        self.receive("securities", data, error, reqid, last, self.add_record)

    def onRspQryExecOrder(
        self, data: dict, error: dict, reqid: int, last: bool
    ) -> None:
        self.receive("exercises", data, error, reqid, last, self.add_record)

    def throttle(self) -> None:
        now = monotonic()
        if now < self.next_trade:
            raise RuntimeError("RATE_LIMIT")
        self.next_trade = now + self.trade_interval

    def fresh(self, table: str) -> dict:
        if (
            table not in self.updated
            or monotonic() - self.updated[table] > self.max_age
        ):
            raise RuntimeError("STALE_" + table.upper())
        return self.snapshots[table]

    def require_ready(self) -> None:
        if (
            not (
                self.online
                and self.settled
                and self.login_status
                and self.contract_inited
                and self.orders_ready
                and self.trades_ready
            )
            or self.gateway.closed
            or self.uncertain
            or (self.require_md and not self.gateway.md_api.login_status)
            or self.action.get("status") in ("uncertain", "submitted")
        ):
            raise RuntimeError("SOPT_NOT_READY")
        self.fresh("accounts")
        self.fresh("positions")

    def holding(self, c: ContractData, side: Direction, hedge: str) -> dict:
        pos = self.fresh("positions").get((c.vt_symbol, side))
        return (pos.extra if pos else {}).get(hedge, dict(volume=0, available=0))

    def check_security(self, table: str, market: str, symbol: str, needed: int) -> None:
        row = self.fresh(table).get((market, symbol))
        if not row:
            raise PermissionError("MISSING_SECURITY")
        if table == "locked":
            free = row["Volume"] - row["FrozenVolume"]
        else:
            free = row["Position"] - row["TotalFrozen"]
        reserved = 0
        for order in self.orders.values():
            if (
                not order.is_active()
                or order.exchange.value != market
                or order.offset != Offset.OPEN
            ):
                continue
            c = self.gateway.contracts[order.symbol]
            if (
                c.option_portfolio == symbol + "_O"
                and order.direction == Direction.SHORT
                and (order.extra or {}).get("hedge")
                in ("", None, sdk.THOST_FTDC_HF_Covered)
                and (table == "locked" or market == Exchange.SZSE.value)
            ):
                reserved += (order.volume - order.traded) * c.size
        total = row["Volume"] if table == "locked" else row["Position"]
        if min(free, total - reserved) < needed:
            raise PermissionError("INSUFFICIENT_SECURITY")

    @serialized
    def submit(
        self,
        kind: str,
        exchange: Exchange,
        symbol: str,
        volume: int,
        original: str = "",
        before_send: Callable | None = None,
    ) -> int:
        market = exchange.value
        if (
            exchange not in (Exchange.SSE, Exchange.SZSE)
            or not quantity(volume)
            or volume > 2147483647
            or self.order_ref >= 999999999999
        ):
            raise ValueError("INVALID_REQUEST")
        if kind != "withdraw":
            self.require_ready()
        elif not self.login_status or self.gateway.closed:
            raise RuntimeError("OFFLINE")
        ref = str(self.order_ref + 1)
        payload = dict(
            **self.identity(),
            UserID=self.userid,
            ExchangeID=market,
            InstrumentID=symbol,
            RequestID=self.reqid + 1,
        )
        front, session = self.frontid, self.sessionid
        if kind in ("lock", "unlock"):
            if exchange != Exchange.SSE or not any(
                c.exchange == exchange
                and c.option_portfolio == symbol + "_O"
                and c.option_type == OptionType.CALL
                for c in self.gateway.contracts.values()
            ):
                raise ValueError("INVALID_LOCK_TARGET")
            self.check_security(
                "securities" if kind == "lock" else "locked", market, symbol, volume
            )
            payload.update(
                LockRef=ref,
                Volume=volume,
                LockType=sdk.THOST_FTDC_LCKT_Lock
                if kind == "lock"
                else sdk.THOST_FTDC_LCKT_Unlock,
            )
            send = self.reqLockInsert
        elif kind == "exercise":
            c = self.gateway.contracts[symbol]
            now = datetime.now(CHINA_TZ)
            rule = self.rules[market]
            if (
                c.exchange != exchange
                or c.option_type not in (OptionType.CALL, OptionType.PUT)
                or not c.option_expiry
                or c.option_expiry.date() != now.date()
                or self.day != now.strftime("%Y%m%d")
                or not any(
                    a <= now.strftime("%H:%M:%S") < b for a, b in rule["windows"]
                )
            ):
                raise ValueError("OUTSIDE_EXERCISE_WINDOW")
            if (
                self.holding(c, Direction.LONG, sdk.THOST_FTDC_HF_Speculation)[
                    "available"
                ]
                < volume
            ):
                raise PermissionError("INSUFFICIENT_RIGHTS")
            fee = number(rule["fee"])
            if fee < 0 or c.option_strike <= 0:
                raise ValueError("INVALID_EXERCISE_RULE")
            needed = Decimal(str(fee)) * volume
            if c.option_type == OptionType.CALL:
                needed += Decimal(str(c.option_strike)) * volume * c.size
            else:
                self.check_security(
                    "securities",
                    market,
                    c.option_portfolio.removesuffix("_O"),
                    volume * c.size,
                )
            if Decimal(str(self.snapshots["accounts"][self.userid].available)) < needed:
                raise PermissionError("INSUFFICIENT_FUNDS")
            payload.update(
                ExecOrderRef=ref,
                Volume=volume,
                OffsetFlag=sdk.THOST_FTDC_OF_Close,
                HedgeFlag=sdk.THOST_FTDC_HF_Speculation,
                ActionType=sdk.THOST_FTDC_ACTP_Exec,
                PosiDirection=sdk.THOST_FTDC_PD_Long,
                ReservePositionFlag=sdk.THOST_FTDC_EOPF_UnReserve,
                CloseFlag=sdk.THOST_FTDC_EOCF_NotToClose,
            )
            send = self.reqExecOrderInsert
        elif kind == "withdraw":
            row = self.fresh("exercises")[original]
            if (
                row["ExchangeID"] != market
                or row["InstrumentID"] != symbol
                or row["Volume"] != volume
                or row["ExecResult"] != sdk.THOST_FTDC_OER_NoExec
                or row["OrderSubmitStatus"] != sdk.THOST_FTDC_OSS_Accepted
            ):
                raise ValueError("NOT_WITHDRAWABLE")
            ref, front, session = row["ExecOrderRef"], row["FrontID"], row["SessionID"]
            payload.update(
                ExecOrderRef=ref,
                FrontID=front,
                SessionID=session,
                ExecOrderSysID=row["ExecOrderSysID"],
                ExecOrderActionRef=self.reqid + 1,
                ActionFlag=sdk.THOST_FTDC_AF_Delete,
            )
            send = self.reqExecOrderAction
        else:
            raise ValueError("UNKNOWN_ACTION")
        self.throttle()
        self.reqid += 1
        self.order_ref += 1
        op = dict(
            trading_day=self.day,
            kind=kind,
            request=self.reqid,
            id=f"{front}_{session}_{ref}",
            symbol=symbol,
            market=market,
            volume=volume,
            status="uncertain",
        )
        locking = kind in ("lock", "unlock")
        if locking:
            if before_send:
                before_send(self.token(op))
            self.lock_ops[op["id"]] = op
            self.lock_deadline = monotonic() + 30
            self.synchronize("locks", "accounts", "positions", "locked", "securities")
        self.action = op
        self.updated.clear()
        self.invalidated = monotonic()
        self.uncertain.add(kind + ":" + op["id"])
        result = send(payload, self.reqid)
        if result:
            raise RuntimeError("SUBMISSION_UNCONFIRMED")
        if locking and result == 0 and op["status"] == "uncertain":
            op["status"] = "submitted"
        return self.reqid

    @serialized
    def report(self, data: dict, locking: bool) -> None:
        act = self.action
        if (
            not self.login_status
            or not self.matches(data)
            or data.get("TradingDay") != self.day
            or any(data.get(k) != v for k, v in self.identity().items())
        ):
            return
        if locking:
            try:
                row = self.lock_row(data)
            except (KeyError, TypeError, ValueError):
                return
            self.resolve_lock(row)
            self.updated.clear()
            self.invalidated = monotonic()
            return
        ref = data.get("ExecOrderRef")
        if (
            act.get("kind") not in ("exercise", "withdraw")
            or act["id"] != f"{data.get('FrontID')}_{data.get('SessionID')}_{ref}"
            or data.get("InstrumentID") != act["symbol"]
            or data.get("ExchangeID") != act["market"]
            or data.get("Volume") != act["volume"]
            or (
                act["kind"] != "withdraw"
                and data.get("RequestID") not in (None, 0, act["request"])
            )
        ):
            return
        submit = data.get("OrderSubmitStatus")
        if submit in (
            sdk.THOST_FTDC_OSS_InsertRejected,
            sdk.THOST_FTDC_OSS_CancelRejected,
        ):
            state = "rejected"
        else:
            result = data.get("ExecResult")
            state = (
                {
                    "c": "withdrawn",
                    "0": "executed",
                    "n": "confirmed"
                    if submit == "3" and act["kind"] == "exercise"
                    else "submitted",
                }.get(result, "rejected" if result in "12346789" else "uncertain")
                if isinstance(result, str)
                else "uncertain"
            )
        if act["status"] in ("executed", "withdrawn", "rejected") or (
            act["status"] == "confirmed" and state in ("submitted", "uncertain")
        ):
            return
        if state not in ("uncertain", "submitted"):
            self.uncertain.discard(act["kind"] + ":" + act["id"])
        act.update(
            status=state,
            submit=submit,
            result=data.get("ExecResult"),
        )
        self.updated.clear()
        self.invalidated = monotonic()

    def onRtnLock(self, data: dict) -> None:
        self.report(data, True)

    def onRtnExecOrder(self, data: dict) -> None:
        self.report(data, False)

    @serialized
    def action_error(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        act = next(
            (op for op in self.lock_ops.values() if op["request"] == reqid), self.action
        )
        if (
            act.get("request") == reqid
            and act.get("status") in ("submitted", "uncertain")
            and self.matches(data)
            and error.get("ErrorID")
        ):
            if act["kind"] in ("lock", "unlock", "exercise", "withdraw"):
                ref = data.get("LockRef") or data.get("ExecOrderRef")
                if ref and ref != act["id"].split("_")[-1]:
                    return
            self.uncertain.discard(act["kind"] + ":" + act["id"])
            act.update(status="rejected", error=error["ErrorID"])

    def action_return(self, data: dict, error: dict) -> None:
        self.action_error(data, error, data.get("RequestID"), True)

    onRspLockInsert = onRspExecOrderInsert = onRspExecOrderAction = action_error
    onErrRtnLockInsert = onErrRtnExecOrderInsert = onErrRtnExecOrderAction = (
        action_return
    )

    @serialized
    def send_order(
        self,
        req: OrderRequest,
        covered: bool = False,
        before_send: Callable | None = None,
    ) -> str:
        contract = self.gateway.contracts.get(req.symbol)
        if (
            not self.contract_inited
            or not contract
            or self.gateway.closed
            or self.order_ref >= 999999999999
        ):
            raise RuntimeError("SOPT_NOT_READY")
        self.gateway.validate_order(req, contract)
        self.require_ready()
        self.gateway.check_funds(
            req, contract, self.snapshots["accounts"][self.userid].available
        )
        hedge = sdk.THOST_FTDC_HF_Covered if covered else THOST_FTDC_HF_Speculation
        if covered:
            if (
                not quantity(contract.size)
                or contract.option_type != OptionType.CALL
                or (req.offset == Offset.OPEN) != (req.direction == Direction.SHORT)
            ):
                raise ValueError("INVALID_COVERED_ORDER")
            if req.offset == Offset.OPEN:
                market = req.exchange.value
                table = "locked" if req.exchange == Exchange.SSE else "securities"
                self.check_security(
                    table,
                    market,
                    contract.option_portfolio.removesuffix("_O"),
                    req.volume * contract.size,
                )
        if req.offset == Offset.CLOSE:
            side = (
                Direction.SHORT if req.direction == Direction.LONG else Direction.LONG
            )
            bucket = self.holding(contract, side, hedge)
            reserved = sum(
                o.volume - o.traded
                for o in self.orders.values()
                if o.is_active()
                and o.vt_symbol == req.vt_symbol
                and o.direction == req.direction
                and o.offset == Offset.CLOSE
                and (o.extra or {}).get("hedge") in ("", None, hedge)
            )
            if min(bucket["available"], bucket["volume"] - reserved) < req.volume:
                raise PermissionError("INSUFFICIENT_POSITION")
        self.throttle()
        self.order_ref += 1

        tp: tuple = ORDERTYPE_VT2SOPT[req.type]
        price_type: str
        time_condition: str
        volume_condition: str
        price_type, time_condition, volume_condition = tp

        sopt_req: dict = {
            "InstrumentID": req.symbol,
            "ExchangeID": req.exchange.value,
            "LimitPrice": req.price,
            "VolumeTotalOriginal": int(req.volume),
            "OrderPriceType": price_type,
            "Direction": DIRECTION_VT2SOPT.get(req.direction, ""),
            "CombOffsetFlag": OFFSET_VT2SOPT.get(req.offset, ""),
            "OrderRef": str(self.order_ref),
            "InvestorID": self.userid,
            "UserID": self.userid,
            "BrokerID": self.brokerid,
            "CombHedgeFlag": hedge,
            "ContingentCondition": THOST_FTDC_CC_Immediately,
            "ForceCloseReason": THOST_FTDC_FCC_NotForceClose,
            "IsAutoSuspend": 0,
            "TimeCondition": time_condition,
            "VolumeCondition": volume_condition,
            "MinVolume": 1,
        }

        self.reqid += 1
        sopt_req["RequestID"] = self.reqid
        orderid = f"{self.frontid}_{self.sessionid}_{self.order_ref}"
        order = req.create_order_data(orderid, self.gateway_name)
        vars(order)["trading_day"] = self.day
        order.extra = {"hedge": hedge}
        if before_send:
            before_send(order.vt_orderid)
        self.action = dict(
            kind="covered" if covered else "order",
            id=orderid,
            request=self.reqid,
            status="uncertain",
        )
        self.updated.clear()
        self.invalidated = monotonic()
        self.uncertain.add(orderid)
        self.submissions[str(self.order_ref)] = (self.reqid, order)
        if req.reference:
            self.references[req.reference] = orderid
        if self.reqOrderInsert(sopt_req, self.reqid):
            self.gateway.write_log("Order submission unconfirmed")
            return ""
        if orderid not in self.orders:
            self.orders[orderid] = order
            self.gateway.on_order(order)
        return order.vt_orderid

    @serialized
    def cancel_order(self, req: CancelRequest) -> None:
        order = self.orders.get(req.orderid)
        if (
            self.gateway.closed
            or not self.contract_inited
            or not order
            or order.vt_symbol != req.vt_symbol
            or not order.is_active()
        ):
            raise ValueError("ACTIVE_ORDER_NOT_FOUND")
        frontid: str
        sessionid: str
        order_ref: str
        frontid, sessionid, order_ref = req.orderid.split("_")

        sopt_req: dict = {
            "InstrumentID": req.symbol,
            "ExchangeID": req.exchange.value,
            "UserID": self.userid,
            "OrderRef": order_ref,
            "FrontID": int(frontid),
            "SessionID": int(sessionid),
            "ActionFlag": THOST_FTDC_AF_Delete,
            "BrokerID": self.brokerid,
            "InvestorID": self.userid,
        }

        self.reqid += 1
        sopt_req["RequestID"] = self.reqid
        self.throttle()
        self.updated.clear()
        self.invalidated = monotonic()
        self.action = dict(
            kind="cancel", id=req.orderid, request=self.reqid, status="uncertain"
        )
        self.cancels[self.reqid] = getattr(req, "reference", "")
        if self.reqOrderAction(sopt_req, self.reqid):
            raise RuntimeError("CANCEL_UNCONFIRMED")

    def close(self) -> None:
        with self.lock:
            self.invalidate()
            if not self.connect_status:
                return
            self.connect_status = False
        self.exit()


def get_option_index(strike_price: float, exchange_instrument_id: str) -> str:
    """获取期权指数"""
    exchange_instrument_id = exchange_instrument_id.replace(" ", "")

    if "M" in exchange_instrument_id:
        n: int = exchange_instrument_id.index("M")
    elif "A" in exchange_instrument_id:
        n = exchange_instrument_id.index("A")
    elif "B" in exchange_instrument_id:
        n = exchange_instrument_id.index("B")
    else:
        return str(strike_price)

    index: str = exchange_instrument_id[n:]
    option_index: str = f"{strike_price:.3f}-{index}"

    return option_index
