# VeighNa框架的CTP期权（ETF）交易接口

<p align="center">
  <img src ="https://vnpy.oss-cn-shanghai.aliyuncs.com/vnpy-logo.png"/>
</p>

<p align="center">
    <img src ="https://img.shields.io/badge/version-3.7.5.2.post1-blueviolet.svg"/>
    <img src ="https://img.shields.io/badge/platform-windows-yellow.svg"/>
    <img src ="https://img.shields.io/badge/python-3.10|3.11|3.12|3.13-blue.svg" />
    <img src ="https://img.shields.io/github/license/vnpy/vnpy.svg?color=orange"/>
</p>

## 说明

Windows x64 使用官方 SOPT 3.7.5_P2。CP 和 PRO 共用头文件及绑定，分别链接对应的官方库。

Windows x64 SDK 压缩包及 SHA-256

- CP `traderAPI_3.7.5_P2_CP_20260625.zip`  `61de9c816f3a6852b395e02886d65acddfcdc1dd16d8b4512b21cb64f2f40745`
- PRO `traderAPI_3.7.5_P2_20260806.zip`  `74ab32bb5bf4736775f87118278a75d295fdacd6d657c175a274ebd90775c9a3`

## 构建和安装

官方 SDK 不随源码分发。将对应官方 ZIP 原样放在仓库的 sdk/ 目录，或通过 --sdk-dir 指定所在目录。构建脚本核对 SHA-256 后在临时目录中提取 x64 文件。

在 Visual Studio x64 开发环境中使用 uv 和 Python 3.13，按目标选择一条命令。

```
uv run --no-project --python 3.13 python build_wheel.py CP
uv run --no-project --python 3.13 python build_wheel.py PRO
```

将 dist/ 中带有 +cp 或 +pro 的 wheel 分别安装到独立环境。请使用上述构建入口，直接安装源码不会提取 SDK。

## 使用

以脚本方式启动（script/run.py）：

```
from vnpy.event import EventEngine
from vnpy.trader.engine import MainEngine
from vnpy.trader.ui import MainWindow, create_qapp

from vnpy_sopt import SoptGateway


def main():
    """主入口函数"""
    qapp = create_qapp()

    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    main_engine.add_gateway(SoptGateway)
    
    main_window = MainWindow(main_engine, event_engine)
    main_window.showMaximized()

    qapp.exec()


if __name__ == "__main__":
    main()
```

### Public record and operation API

Use query_records(*tables) to prioritize reads. record_snapshot(table) accepts
securities, locked, locks or positions. Check valid before consuming items.
Only a live empty list proves no holdings. pending describes a refresh while
completed_at belongs to the last completed batch. Position rows separate
ordinary and covered volume and availability by direction.

lock_security(exchange, symbol, volume, unlock=False, before_send=save)
calls save(token) before the SDK request. Persist that token privately with
the client request. lock_result(token) returns submitted, confirmed, rejected
or uncertain. A validation failure before save means no submission. After
save never retry the write. Query locks to reconcile the same trading day.
send_order and send_covered accept the same callback with a vt_orderid.
