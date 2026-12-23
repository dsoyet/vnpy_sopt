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

        self.count: int = 0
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

    def send_order(self, req: OrderRequest) -> str:
        """委托下单"""
        return cast(str, self.td_api.send_order(req))

    def cancel_order(self, req: CancelRequest) -> None:
        """委托撤单"""
        self.td_api.cancel_order(req)

    def unsubscribe(self, req: SubscribeRequest) -> None:
        md = self.md_api
        if req.symbol in md.subscribed:
            md.subscribed.discard(req.symbol)
            if md.login_status and not self.closed:
                md.unSubscribeMarketData(req.symbol)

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
        self.count += 1
        if self.count < 2:
            return
        self.count = 0

        func: Callable[[], None] = self.query_functions.pop(0)
        func()
        self.query_functions.append(func)

    def init_query(self) -> None:
        """初始化查询任务"""
        self.query_functions: list = [self.query_account, self.query_position]
        self.event_engine.register(EVENT_TIMER, self.process_timer_event)


class SoptMdApi(MdApi):
    """对接期权 CTP 柜台的行情接口。"""

    def __init__(self, gateway: SoptGateway) -> None:
        """构造函数"""
        super().__init__()

        self.gateway: SoptGateway = gateway
        self.gateway_name: str = gateway.gateway_name

        self.reqid: int = 0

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
        self.reqid += 1
        self.login_status = False
        self.gateway.observe_state(market_data_connected=False)

    def onRspUserLogin(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        if self.gateway.closed or not last or reqid != self.reqid or not reqid:
            return
        self.reqid += 1
        self.login_status = (
            bool(data)
            and not error.get("ErrorID")
            and (not data.get("UserID") or data["UserID"] == self.userid)
        )
        self.gateway.observe_state(market_data_connected=self.login_status)
        if self.login_status:
            for symbol in tuple(self.subscribed):
                self.subscribeMarketData(symbol)
        else:
            self.gateway.write_error("Market login failed", error)

    def onRspError(self, error: dict, reqid: int, last: bool) -> None:
        """请求报错回报"""
        if reqid == self.reqid:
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
        if self.reqUserLogin(req, self.reqid):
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
        self.pending_id = self.reqid
        self.pending = stage
        self.deadline = monotonic() + 30
        self.rows = {}
        if stage in ("accounts", "positions"):
            self.publish = self.gateway.begin_snapshot(stage)
        if stage in ("accounts", "positions", "contracts", "orders", "trades"):
            self.next_query = monotonic() + 1
        try:
            result = send(payload, self.reqid)
        except Exception:
            self.fail()
            return
        if result:
            self.fail()

    def fail(self) -> None:
        stage, self.pending = self.pending, ""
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
        rows, self.rows = self.rows, {}
        self.pending = ""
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
        self.orders[order.orderid] = order
        self.gateway.on_order(order)
        self.gateway.write_error("Order rejected", error)

    def onErrRtnOrderInsert(self, data: dict, error: dict) -> None:
        self.onRspOrderInsert(data, error, data.get("RequestID"), True)

    @serialized
    def onRspOrderAction(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        if error.get("ErrorID") and self.matches(data) and reqid in self.cancels:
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
        vars(trade)["trading_day"] = self.day
        return trade

    def emit_trade(self, trade: TradeData) -> None:
        if trade.tradeid not in self.trades:
            self.trades.add(trade.tradeid)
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

    @serialized
    def send_order(self, req: OrderRequest) -> str:
        contract = self.gateway.contracts.get(req.symbol)
        if (
            not self.contract_inited
            or not contract
            or self.gateway.closed
            or self.order_ref >= 999999999999
        ):
            raise RuntimeError("SOPT_NOT_READY")
        self.gateway.validate_order(req, contract)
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
            "CombHedgeFlag": THOST_FTDC_HF_Speculation,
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
