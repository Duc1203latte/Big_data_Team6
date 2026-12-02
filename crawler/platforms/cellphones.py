"""Crawler cho CellphoneS.

- Trang danh sách: từ 2026-11-19 CellphoneS đổi giao diện (Next.js), HTML trang danh mục
  (ví dụ https://cellphones.com.vn/mobile.html) không còn thẻ sản phẩm; trình duyệt tải danh sách
  bằng JavaScript qua API GraphQL api.cellphones.com.vn/v2/graphql/query (chỉ nhận POST, không có
  robots.txt). Đã kiểm chứng ngày 2026-11-21. fetch() làm 2 bước:
    1. Lấy category_id của trang: đọc từ khối pageData trong HTML trang danh mục, chỉ tải một lần
       cho mỗi trang trong suốt tiến trình (giữ trong bộ nhớ).
    2. POST truy vấn products: trang 1, 20 sản phẩm, xếp theo lượt xem giống mặc định của trang web.
  Body JSON của API là payload thô lưu vào RawResponse.
- Trang chi tiết: vẫn là HTML, có JSON-LD Product (giá, tồn kho, thương hiệu, sku, điểm sao,
  số đánh giá, bảng thông số additionalProperty). Không đổi.

Quy ước (đã thống nhất):
- product_id = slug trong URL ("iphone-18-pro"), cũng chính là "sku" CellphoneS khai
  trong JSON-LD và url_key của API. Giữ slug (không dùng product_id dạng số của API) để
  khớp dữ liệu đã crawl trước đó. sku_id = None.
- CellphoneS tự bán hàng, không phải marketplace: seller_id, seller_name = None.
- Giá ở API: special_price là giá bán, price là giá gốc; special_price = 0 nghĩa là không giảm
  giá, khi đó giá bán là price và không có giá gốc (giống trang web: special_price || price).
- stock_available_id (46...) chưa rõ nghĩa từng mã nên in_stock = None, chỉ giữ mã ở stock_status_raw.
"""

import json
import logging
import re
from typing import Any

from bs4 import BeautifulSoup
from pydantic import ValidationError

from common.ids import make_raw_hash
from common.schema import Event, PriceEvent, ProductEvent, ProductRef, RawResponse
from platforms.base import Platform
from platforms.parsing import (
    as_dict,
    availability_to_bool,
    first_image,
    first_offer,
    json_ld,
    parse_vnd,
    slug_from_url,
    to_int,
    to_rating,
    to_str,
)

logger = logging.getLogger(__name__)


BASE_URL = "https://cellphones.com.vn"
LISTING_API = "https://api.cellphones.com.vn/v2/graphql/query"
LISTING_PAGE_SIZE = 20

# Tham số lọc giống trang web gửi (đọc từ JS của trang danh mục ngày 2026-11-21): province_id 30,
# các trạng thái kho [46, 56, 152, 4920] (còn hàng, đặt trước, ...), khoảng giá 0 - 193 triệu.
# Thiếu một trong các trường của static thì API trả GRAPHQL_VALIDATION_FAILED.
LISTING_QUERY = """query GetProductsByCateId {
  products(
    filter: {
      static: {
        categories: ["%(category_id)d"],
        province_id: 30,
        stock: {from: 0},
        stock_available_id: [46, 56, 152, 4920],
        filter_price: {from: 0, to: 193000000}
      },
      dynamic: {}
    },
    page: 1,
    size: %(size)d,
    sort: [{view: desc}]
  ) {
    general { product_id name url_key url_path review { total_count average_rating } }
    filterable { price special_price stock_available_id }
  }
}"""

# HTML trang danh mục (Next.js) có khối pageData: {"id":149,"category_id":3,...}, nằm trong chuỗi JS
# nên dấu " bị escape thành \"
_CATEGORY_ID_RE = re.compile(r'pageData\\?"\s*:\s*\{.{0,400}?\\?"category_id\\?"\s*:\s*(\d+)', re.S)


def category_id_from_html(html: str) -> int | None:
    """category_id của trang danh mục, đọc từ pageData. Không thấy (đổi giao diện) -> None."""
    match = _CATEGORY_ID_RE.search(html)
    return int(match.group(1)) if match else None


def api_number(value: Any) -> int | None:
    """Giá trong API là số thực (3.869e+07) -> int. Không phải số -> None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return int(value)


class CellphonesPlatform(Platform):
    name = "cellphones"

    def __init__(self, http, crawler_version: str) -> None:
        super().__init__(http, crawler_version)
        self._category_ids: dict[str, int] = {}     # link trang danh mục -> category_id

    async def discover(self, category: str):
        """Mỗi danh mục ("mobile/apple") một trang: 20 sản phẩm nhiều lượt xem nhất, như trước khi đổi giao diện."""
        yield ProductRef(platform=self.name, kind="listing", url=f"{BASE_URL}/{category}.html",
                         category=category)

    async def fetch(self, ref: ProductRef) -> RawResponse:
        if ref.kind != "listing":
            # Trang chi tiết: ref.url là link trang HTML
            resp = await self.http.get(ref.url)
            return self.make_raw(ref, resp.status_code, resp.text, resp.headers.get("content-type"))

        category_id = self._category_ids.get(ref.url)
        if category_id is None:
            page = await self.http.get(ref.url)
            category_id = category_id_from_html(page.text) if page.status_code == 200 else None
            if category_id is None:
                # Trả nguyên trang HTML: parse() thấy không phải JSON thì log và bỏ qua
                logger.warning("No category_id in %s (HTTP %s, page layout changed?)", ref.url, page.status_code)
                return self.make_raw(ref, page.status_code, page.text, page.headers.get("content-type"))
            self._category_ids[ref.url] = category_id

        query = LISTING_QUERY % {"category_id": category_id, "size": LISTING_PAGE_SIZE}
        resp = await self.http.post(LISTING_API, json={"query": query})
        return self.make_raw(ref, resp.status_code, resp.text, resp.headers.get("content-type"))

    def parse(self, raw: RawResponse) -> list[Event]:
        if raw.status_code != 200:
            logger.warning("Skip %s: HTTP %s", raw.ref.url, raw.status_code)
            return []
        raw_hash = make_raw_hash(raw.body)
        if raw.kind == "listing":
            return self._parse_listing(raw, raw_hash)
        return self._parse_detail(BeautifulSoup(raw.body, "html.parser"), raw, raw_hash)

    def _parse_listing(self, raw: RawResponse, raw_hash: str) -> list[Event]:
        try:
            body = json.loads(raw.body)
        except ValueError:
            logger.warning("Skip %s: listing response is not JSON", raw.ref.url)
            return []
        body = as_dict(body)
        if body.get("errors"):
            logger.warning("Skip %s: API error %s", raw.ref.url, str(body["errors"])[:300])
        products = as_dict(body.get("data")).get("products") or []
        if not products and not body.get("errors"):
            logger.warning("No products in API response for %s", raw.ref.url)

        events: list[Event] = []
        for item in products:
            general = as_dict(as_dict(item).get("general"))
            prices = as_dict(as_dict(item).get("filterable"))
            if not general:
                continue        # trang web cũng bỏ các mục không có general
            url_path = to_str(general.get("url_path"))
            url = f"{BASE_URL}/{url_path.lstrip('/')}" if url_path else None
            review = as_dict(general.get("review"))
            price, special = prices.get("price"), prices.get("special_price")
            # special_price > 0: đang giảm giá (giá bán = special_price, giá gốc = price)
            discounted = (api_number(special) or 0) > 0
            current_value = special if discounted else price
            try:
                events.append(PriceEvent(
                    platform=self.name,
                    product_id=to_str(general.get("url_key")) or slug_from_url(url),
                    url=url,
                    name_raw=to_str(general.get("name")),
                    source="listing",
                    price_current=api_number(current_value),
                    price_current_raw=to_str(api_number(current_value)),
                    price_original=api_number(price) if discounted else None,
                    price_original_raw=to_str(api_number(price)) if discounted else None,
                    stock_status_raw=to_str(prices.get("stock_available_id")),
                    rating_avg=to_rating(review.get("average_rating")),
                    rating_count=to_int(review.get("total_count")),
                    review_count=to_int(review.get("total_count")),
                    event_time=raw.fetched_at,
                    crawler_version=self.crawler_version,
                    raw_hash=raw_hash,
                ))
            except ValidationError as exc:
                logger.warning("Skip listing item %s: %s", url, exc.errors()[0]["msg"])
        return events

    def _parse_detail(self, soup: BeautifulSoup, raw: RawResponse, raw_hash: str) -> list[Event]:
        product = json_ld(soup, "Product")
        if not product:
            logger.warning("Skip %s: no JSON-LD Product", raw.ref.url)
            return []
        offer = first_offer(product)
        rating = as_dict(product.get("aggregateRating"))
        url = to_str(offer.get("url")) or raw.ref.url
        product_id = to_str(product.get("sku")) or slug_from_url(url)

        # Breadcrumb: bỏ phần tử đầu (trang chủ) và cuối (tên sản phẩm)
        crumbs = json_ld(soup, "BreadcrumbList").get("itemListElement") or []
        names = [as_dict(as_dict(c).get("item")).get("name") or as_dict(c).get("name") for c in crumbs]
        category = " > ".join(n for n in names[1:-1] if n) or None

        specs = {
            as_dict(p).get("name"): as_dict(p).get("value")
            for p in product.get("additionalProperty") or []
            if as_dict(p).get("name")
        }
        price_raw = to_str(offer.get("price"))
        try:
            product_event = ProductEvent(
                platform=self.name,
                product_id=product_id,
                url=url,
                name_raw=product.get("name"),
                brand_raw=to_str(as_dict(product.get("brand")).get("name")),
                category_raw=category,
                specs_raw=specs,
                image_url=first_image(product.get("image")),
                rating_avg=to_rating(rating.get("ratingValue")),
                rating_count=to_int(rating.get("reviewCount")),
                event_time=raw.fetched_at,
                crawler_version=self.crawler_version,
                raw_hash=raw_hash,
            )
            price_event = PriceEvent(
                platform=self.name,
                product_id=product_id,
                url=url,
                name_raw=product.get("name"),
                source="detail",
                price_current=parse_vnd(price_raw),
                price_current_raw=price_raw,
                in_stock=availability_to_bool(offer.get("availability")),
                stock_status_raw=to_str(offer.get("availability")),
                rating_avg=to_rating(rating.get("ratingValue")),
                rating_count=to_int(rating.get("reviewCount")),
                review_count=to_int(rating.get("reviewCount")),
                event_time=raw.fetched_at,
                crawler_version=self.crawler_version,
                raw_hash=raw_hash,
            )
        except ValidationError as exc:
            logger.warning("Skip detail %s: %s", raw.ref.url, exc.errors()[0]["msg"])
            return []
        return [product_event, price_event]
