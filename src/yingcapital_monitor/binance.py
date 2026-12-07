from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any


BASE_URL = "https://www.binance.com/bapi/futures/v1/friendly/future/copy-trade"
MILLISECONDS_PER_DAY = 86_400_000


class BinanceError(RuntimeError):
    pass


class OperationDataUnavailable(BinanceError):
    """接口无法提供可验证的公开操作记录。"""


@dataclass(frozen=True)
class BinanceOperationsSnapshot:
    detail: dict[str, Any]
    order_rows: list[dict[str, Any]]
    total: int
    index_value: str | None
    start_time_ms: int | None = None
    end_time_ms: int | None = None
    coverage_complete: bool | None = None


class BinanceClient:
    def __init__(
        self,
        portfolio_id: str,
        *,
        timeout: float = 25,
        max_attempts: int = 3,
    ) -> None:
        self.portfolio_id = portfolio_id
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.headers = {
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 YingCapitalOperationMonitor/2.0",
            "clienttype": "web",
            "Origin": "https://www.binance.com",
            "Referer": (
                "https://www.binance.com/zh-CN/copy-trading/lead-details/"
                f"{portfolio_id}"
            ),
        }

    def _request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> Any:
        url = f"{BASE_URL}/{path}"
        data: bytes | None = None
        if method == "GET":
            query = urllib.parse.urlencode({"portfolioId": self.portfolio_id})
            url = f"{url}?{query}"
        elif payload is not None:
            data = json.dumps(payload, separators=(",", ":")).encode("utf-8")

        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            request = urllib.request.Request(
                url=url,
                data=data,
                headers=self.headers,
                method=method,
            )
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    result = json.loads(response.read().decode("utf-8"))
                if (
                    not isinstance(result, dict)
                    or result.get("success") is not True
                    or result.get("code") != "000000"
                ):
                    raise BinanceError(
                        "币安接口返回失败："
                        f"code={getattr(result, 'get', lambda *_: None)('code')} "
                        f"message={getattr(result, 'get', lambda *_: None)('message')}"
                    )
                return result.get("data")
            except urllib.error.HTTPError as error:
                last_error = error
                if error.code not in {429, 500, 502, 503, 504}:
                    break
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as error:
                last_error = error

            if attempt < self.max_attempts:
                time.sleep(2 ** (attempt - 1))

        raise BinanceError(f"币安接口请求失败：{last_error}") from last_error

    def fetch_operations_window(
        self, start_ms: int, end_ms: int, *, page_size: int = 100, max_pages: int = 3
    ) -> BinanceOperationsSnapshot:
        if not 0 < start_ms < end_ms:
            raise ValueError("操作记录时间范围无效")
        detail = self._request("GET", "lead-portfolio/detail")
        if not isinstance(detail, dict) or str(detail.get("leadPortfolioId")) != self.portfolio_id:
            raise BinanceError("币安返回了不匹配的项目 ID")
        rows: list[dict[str, Any]] = []
        seen_rows: set[str] = set()
        seen_cursors: set[str] = set()
        cursor: str | None = None
        total: int | None = None
        complete = False
        for _ in range(max_pages):
            payload = {
                "portfolioId": self.portfolio_id, "startTime": start_ms, "endTime": end_ms,
                "pageSize": page_size,
            }
            if cursor is None:
                payload["pageNumber"] = 1
            else:
                payload["indexValue"] = cursor
            data = self._request("POST", "lead-portfolio/order-history", payload)
            if not isinstance(data, dict) or not isinstance(data.get("list"), list):
                raise OperationDataUnavailable("操作记录页格式无效")
            items = data["list"]
            if len(items) > page_size or not all(isinstance(row, dict) for row in items):
                raise OperationDataUnavailable("操作记录行格式无效")
            value = data.get("total")
            if isinstance(value, bool) or not (isinstance(value, int) or isinstance(value, str) and value.isdigit()):
                raise OperationDataUnavailable("币安未返回有效的区间总数")
            page_total = int(value)
            if page_total < 0:
                raise OperationDataUnavailable("币安返回了负数总数")
            if total is None:
                total = page_total
            before = len(seen_rows)
            for row in items:
                key = json.dumps(row, sort_keys=True, separators=(",", ":"))
                if key not in seen_rows:
                    seen_rows.add(key)
                    rows.append(row)
            if total != page_total:
                break
            if len(rows) == total:
                complete = True
                break
            next_cursor = data.get("indexValue")
            if (len(rows) > total or len(rows) == before or not isinstance(next_cursor, str)
                    or not next_cursor or next_cursor in seen_cursors):
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        return BinanceOperationsSnapshot(detail, rows, total if total is not None else 0,
                                         cursor, start_ms, end_ms, complete)

    def fetch_operations(
        self,
        *,
        lookback_days: int = 7,
        page_size: int = 100,
    ) -> BinanceOperationsSnapshot:
        detail = self._request("GET", "lead-portfolio/detail")
        if not isinstance(detail, dict):
            raise BinanceError("币安项目详情格式无效")
        if str(detail.get("leadPortfolioId")) != self.portfolio_id:
            raise BinanceError("币安返回了不匹配的项目 ID")

        end_time = int(time.time() * 1000)
        history = self._request(
            "POST",
            "lead-portfolio/order-history",
            {
                "portfolioId": self.portfolio_id,
                "startTime": end_time - lookback_days * MILLISECONDS_PER_DAY,
                "endTime": end_time,
                "pageNumber": 1,
                "pageSize": page_size,
            },
        )
        if not isinstance(history, dict):
            raise OperationDataUnavailable(
                "最新操作记录 data 为空或格式无效，不能确认交易状态"
            )

        rows = history.get("list")
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise OperationDataUnavailable(
                "最新操作记录 list 为空或格式无效，不能确认交易状态"
            )

        try:
            total = int(history.get("total", len(rows)))
        except (TypeError, ValueError):
            total = len(rows)
        return BinanceOperationsSnapshot(
            detail=detail,
            order_rows=rows,
            total=total,
            index_value=(
                str(history["indexValue"])
                if history.get("indexValue") is not None
                else None
            ),
        )
