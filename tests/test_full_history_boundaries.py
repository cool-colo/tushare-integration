import json
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from tushare_integration.spiders.index.sw import IndexMemberAllSpider, IndexMemberSpider
from tushare_integration.spiders.stock.basic import (
    STSpider,
    StockManagers,
    StockNameChangeSpider,
    StockNewShareSpider,
    StockRewards,
)
from tushare_integration.spiders.stock.financial import (
    BalanceSheetSpider,
    CashFlowSpider,
    DisclosureDateSpider,
    DividendSpider,
    ExpressSpider,
    FinaAuditSpider,
    FinaIndicatorSpider,
    FinaMainBZSpider,
    ForeCastSpider,
    IncomeSpider,
)
from tushare_integration.spiders.stock.margin import SLBLen
from tushare_integration.spiders.stock.market import (
    PledgeDetailSpider,
    PledgeStatSpider,
    RepurchaseSpider,
    ShareFloatSpider,
    Top10FloatHoldersSpider,
    Top10HoldersSpider,
)
from tushare_integration.spiders.stock.quotes import StkNineTurnSpider
from tushare_integration.spiders.stock.special import ReportRCSpider, StkSurvSpider


def make_spider(spider_type, mode="full"):
    spider = spider_type(job_update_type=mode)
    spider.spider_settings = SimpleNamespace(
        tushare_url="https://api.tushare.pro",
        tushare_token="test-token",
        tushare_point=10000,
        database=SimpleNamespace(db_name="default"),
    )
    spider.db_engine = Mock()
    spider.db_engine.query_df.return_value = pd.DataFrame(
        {"ts_code": ["600000.SH"], "index_code": ["801010.SI"]},
    )
    return spider


def request_params(request):
    return json.loads(request.body)["params"]


@pytest.mark.parametrize("spider_type", [
    BalanceSheetSpider, CashFlowSpider, IncomeSpider, ExpressSpider, ForeCastSpider,
    FinaIndicatorSpider, FinaMainBZSpider, DisclosureDateSpider, Top10HoldersSpider, Top10FloatHoldersSpider,
])
def test_weekly_report_requests_start_with_first_quarter_of_2015(spider_type):
    spider = make_spider(spider_type)
    params = request_params(next(iter(spider.start_requests())))
    date_field = "end_date" if spider_type is DisclosureDateSpider else "period"
    assert params[date_field] == "20150331"
    assert make_spider(spider_type, None).get_all_period()[0] == "20100331"


@pytest.mark.parametrize("spider_type", [
    StockManagers, FinaAuditSpider, PledgeDetailSpider, RepurchaseSpider, ShareFloatSpider,
    StkNineTurnSpider, ReportRCSpider, StkSurvSpider,
])
def test_supported_stock_requests_are_limited_in_the_full_job(spider_type):
    full = request_params(next(iter(make_spider(spider_type).start_requests())))
    standalone = request_params(next(iter(make_spider(spider_type, None).start_requests())))
    start = "2015-01-01 00:00:00" if spider_type is StkNineTurnSpider else "20150101"
    assert full == standalone | {"start_date": start}
    assert full["ts_code"] == "600000.SH"


@pytest.mark.parametrize("spider_type", [
    STSpider, StockRewards, DividendSpider, PledgeStatSpider, IndexMemberSpider, IndexMemberAllSpider,
])
def test_endpoints_without_supported_start_date_keep_their_request_shape(spider_type):
    full = request_params(next(iter(make_spider(spider_type).start_requests())))
    standalone = request_params(next(iter(make_spider(spider_type, None).start_requests())))
    assert full == standalone
    assert "start_date" not in full


def test_new_share_requests_start_in_2015_on_weekends():
    full = request_params(next(make_spider(StockNewShareSpider).start_requests()))
    standalone = request_params(next(make_spider(StockNewShareSpider, None).start_requests()))
    assert full["start_date"] == "20150101"
    assert standalone["start_date"] == "20100101"


@pytest.mark.parametrize(("spider_type", "start_date"), [
    (StockNameChangeSpider, "20250101"),
    (ShareFloatSpider, "20150101"),
])
def test_date_filter_is_repeated_on_every_page(spider_type, start_date):
    spider = make_spider(spider_type)
    if isinstance(spider, ShareFloatSpider):
        spider.PAGE_LIMIT = 1
    request = next(iter(spider.start_requests()))
    params = request_params(request)
    assert params["start_date"] == start_date
    response = SimpleNamespace(meta=request.meta)
    spider.parse_response = Mock(return_value={"data": pd.DataFrame({"ts_code": ["600000.SH"]})})
    spider.request_with_requests = Mock(return_value={"data": pd.DataFrame()})
    spider.parse(response)
    spider.request_with_requests.assert_called_once_with(params=params | {"offset": params["limit"]})


def test_refinancing_uses_2025_floor_for_the_weekly_job():
    assert request_params(next(make_spider(SLBLen).start_requests())) == {"start_date": "20250101"}
    assert request_params(next(make_spider(SLBLen, None).start_requests())) == {}
