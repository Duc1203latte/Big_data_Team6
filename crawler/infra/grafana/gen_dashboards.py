"""Sinh 4 dashboard Grafana (JSON provisioning) cho tầng serving.

    python3 infra/grafana/gen_dashboards.py            # ghi vào infra/grafana/provisioning/dashboards/
    python3 infra/grafana/gen_dashboards.py /tmp/out   # ghi ra thư mục khác để so sánh

Grafana tự nạp lại file JSON sau khoảng 10-20 giây, chỉ cần F5. Sửa dashboard thì sửa file này rồi chạy lại,
không sửa JSON bằng tay (lần chạy sau sẽ ghi đè).

Lưu ý khi viết SQL:
- Grafana chèn giá trị "All" của biến NGUYÊN VĂN (không áp :singlequote), nên allValue phải có sẵn dấu nháy.
- Không dùng FINAL trên price_realtime: 10 ô chạy cùng lúc làm ClickHouse (1.5 GB) hết bộ nhớ.
- Chuỗi SQL dùng chỗ giữ @TÊN@ (xem q()), không dùng f-string vì ${...} của Grafana trùng dấu ngoặc.
"""
import json
import re
import sys
from pathlib import Path

OUT_DIR = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "provisioning" / "dashboards"

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
PLUGIN_VERSION = "4.26.0"

# Dữ liệu batch có từ 1/11 (00:00 giờ VN), speed layer từ 4/12
DATA_START = "2026-10-31T17:00:00.000Z"
ALERTS_START = "2026-11-30T17:00:00.000Z"

PLATFORMS = [("tiki", "Tiki", "#3274D9"), ("hoangha", "Hoàng Hà", "#FF9830"), ("tgdd", "TGDD", "#FADE2A"),
             ("fptshop", "FPT Shop", "#73BF69"), ("cellphones", "CellphoneS", "#F2495C")]
CATEGORIES = [("phone", "Điện thoại"), ("laptop", "Laptop"), ("tablet", "Máy tính bảng"), ("watch", "Đồng hồ"),
              ("audio", "Âm thanh"), ("accessory", "Phụ kiện"), ("other", "Khác")]
RULES = [("HISTORY_DEVIATION_UP", "Tăng bất thường", "#F2495C"), ("HISTORY_DEVIATION_DOWN", "Giảm bất thường", "#5794F2"),
         ("CHEAPER_THAN_MARKET", "Rẻ hơn sàn khác", "#FF9830"), ("FAKE_DISCOUNT", "Khuyến mãi ảo", "#B877D9")]

DAY_MS = 86_400_000
GAP_DAILY = DAY_MS + 3_600_000        # hơn 1 ngày không có điểm thì ngắt đường
GAP_CRAWL = 3 * 3_600_000             # crawler chạy vòng 30 phút; hơn 3 giờ không có điểm là máy tắt


def sql_list(values):
    return "[" + ", ".join(f"'{v}'" for v in values) + "]"


def plat(col):
    """Tên sàn hiển thị."""
    return (f"transform(toString({col}), {sql_list(p[0] for p in PLATFORMS)}, "
            f"{sql_list(p[1] for p in PLATFORMS)}, toString({col}))")


def cat(col):
    """Tên danh mục tiếng Việt."""
    return (f"transform(toString({col}), {sql_list(c[0] for c in CATEGORIES)}, "
            f"{sql_list(c[1] for c in CATEGORIES)}, toString({col}))")


def rule_name(col):
    return "multiIf(" + ", ".join(f"{col} = '{r[0]}', '{r[1]}'" for r in RULES) + f", {col})"


def filt(var, col):
    return f"('__all' IN (${{{var}:singlequote}}) OR {col} IN (${{{var}:singlequote}}))"


PARTS = {
    "F_PLAT": filt("platform", "platform"),
    "F_CAT": filt("category", "category"),
    "F_BRAND": filt("brand", "ifNull(brand, 'unknown')"),
}
PARTS["F_PK"] = ("(('__all' IN (${category:singlequote}) AND '__all' IN (${brand:singlequote})) OR product_key IN "
                 "(SELECT product_key FROM bigdata.price_batch_daily WHERE " + PARTS["F_CAT"] + " AND "
                 + PARTS["F_BRAND"] + "))")
PARTS["F_MASTER_PLAT"] = ("('__all' IN (${platform:singlequote}) OR master_id IN (SELECT master_id FROM "
                          "bigdata.price_batch_daily WHERE master_id IS NOT NULL AND " + PARTS["F_PLAT"] + "))")
PARTS["PLAT"] = plat("platform")
PARTS["RT"] = "ingest_source != 'test'"
PARTS["LATEST_SPREAD_DAY"] = "date = (SELECT max(date) FROM bigdata.daily_price_spread WHERE $__dateFilter(date))"
# Giá mới nhất của từng sàn cho sản phẩm đang chọn (trang 2)
PARTS["LATEST"] = ("(SELECT platform, argMax(p, date) AS price FROM (SELECT platform, date, any(name) AS name, "
                   "min(price_last) AS p FROM bigdata.price_serving WHERE master_id = ${product:sqlstring} AND "
                   "$__dateFilter(date) GROUP BY platform, date) GROUP BY platform)")


def q(sql):
    for k, v in PARTS.items():
        sql = sql.replace(f"@{k}@", v)
    assert not re.search(r"@[A-Z_]+@", sql), sql
    return " ".join(sql.split())


# ---------------------------------------------------------------- màu, ánh xạ giá trị

def fixed(color):
    return {"mode": "fixed", "fixedColor": color}


def color_by_name(pairs):
    """Override: cột/series có tên X dùng màu cố định."""
    return [{"matcher": {"id": "byName", "options": name},
             "properties": [{"id": "color", "value": fixed(color)}]} for name, color in pairs]


PLAT_COLORS = color_by_name((p[1], p[2]) for p in PLATFORMS)
RULE_COLORS = color_by_name((r[1], r[2]) for r in RULES)
PLAT_MAPPING = [{"type": "value", "options": {p[1]: {"color": p[2], "index": i} for i, p in enumerate(PLATFORMS)}}]
STATUS_MAPPING = [{"type": "value", "options": {
    "confirmed": {"text": "Đã xác nhận", "color": "red", "index": 0},
    "new": {"text": "Chờ đối soát", "color": "orange", "index": 1},
    "false_positive": {"text": "Báo nhầm", "color": "green", "index": 2}}}]


def steps(*pairs):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in pairs]}


NEUTRAL = steps(("text", None))

# ---------------------------------------------------------------- panel


class Page:
    def __init__(self):
        self.panels = []

    def add(self, panel, x, y, w, h):
        panel["id"] = len(self.panels) + 1
        panel["gridPos"] = {"x": x, "y": y, "w": w, "h": h}
        self.panels.append(panel)


def target(sql, fmt):
    return {"datasource": DS, "editorType": "sql", "format": fmt,
            "queryType": "timeseries" if fmt == 0 else "table",
            "rawSql": q(sql), "refId": "A", "pluginVersion": PLUGIN_VERSION}


def stat(title, sql, unit="locale", desc="", thresholds=NEUTRAL, decimals=None, text=False, mappings=None):
    defaults = {"unit": unit, "color": {"mode": "thresholds"}, "thresholds": thresholds}
    if decimals is not None:
        defaults["decimals"] = decimals
    if mappings:
        defaults["mappings"] = mappings
    return {"type": "stat", "title": title, "description": desc, "datasource": DS, "targets": [target(sql, 1)],
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/" if text else "", "values": False},
                        "colorMode": "value", "graphMode": "none", "justifyMode": "center", "textMode": "value",
                        "orientation": "auto", "wideLayout": True, "showPercentChange": False,
                        "text": {"titleSize": 15}}}


def timeseries(title, sql, unit="locale", desc="", style="line", stack=False, label=None, overrides=(),
               gap=None, step=False, soft_min=None, fmt=0, interval=None, points="auto"):
    custom = {"drawStyle": style, "lineWidth": 2, "fillOpacity": 80 if style == "bars" else 0,
              "gradientMode": "none", "lineInterpolation": "stepAfter" if step else "linear",
              "barAlignment": 0, "showPoints": "never" if style == "bars" else points, "pointSize": 5,
              "spanNulls": False, "insertNulls": gap if gap else False,
              "stacking": {"mode": "normal" if stack else "none", "group": "A"},
              "axisPlacement": "auto", "scaleDistribution": {"type": "linear"},
              "thresholdsStyle": {"mode": "off"}}
    if soft_min is not None:
        custom["axisSoftMin"] = soft_min
    defaults = {"unit": unit, "custom": custom, "color": {"mode": "palette-classic"}}
    if label:
        defaults["displayName"] = "${__field.labels.%s}" % label
    p = {"type": "timeseries", "title": title, "description": desc, "datasource": DS, "targets": [target(sql, fmt)],
         "fieldConfig": {"defaults": defaults, "overrides": list(overrides)},
         "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True, "calcs": []},
                     "tooltip": {"mode": "multi", "sort": "desc"}}}
    if interval:
        p["interval"] = interval
    return p


def barchart(title, sql, desc="", stack=False, overrides=(), log=False):
    return {"type": "barchart", "title": title, "description": desc, "datasource": DS, "targets": [target(sql, 1)],
            "fieldConfig": {"defaults": {"unit": "locale",
                                         "custom": {"fillOpacity": 85, "lineWidth": 0, "gradientMode": "none",
                                                    "axisPlacement": "auto",
                                                    "scaleDistribution": {"type": "log", "log": 10} if log
                                                    else {"type": "linear"}},
                                         "color": {"mode": "palette-classic"}},
                            "overrides": list(overrides)},
            "options": {"orientation": "horizontal", "stacking": "normal" if stack else "none", "showValue": "never",
                        "groupWidth": 0.75, "barWidth": 0.9, "xTickLabelRotation": 0,
                        "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True, "calcs": []},
                        "tooltip": {"mode": "multi", "sort": "desc"}}}


def col(name, display=None, unit=None, decimals=None, width=None, hidden=False, cell=None, mappings=None,
        thresholds=None, minmax=None, color=None, link=False):
    """Override cho một cột bảng."""
    props = []
    if display:
        props.append({"id": "displayName", "value": display})
    if unit:
        props.append({"id": "unit", "value": unit})
    if decimals is not None:
        props.append({"id": "decimals", "value": decimals})
    if width:
        props.append({"id": "custom.width", "value": width})
    if hidden:
        props.append({"id": "custom.hidden", "value": True})
    if cell:
        props.append({"id": "custom.cellOptions", "value": cell})
    if mappings:
        props.append({"id": "mappings", "value": mappings})
    if thresholds:
        props.append({"id": "thresholds", "value": thresholds})
    if minmax:
        props += [{"id": "min", "value": minmax[0]}, {"id": "max", "value": minmax[1]}]
    if color:
        props.append({"id": "color", "value": color})
    if link:
        props.append({"id": "links", "value": [{
            "title": "Xem so giá trên các sàn",
            "url": "/d/bdproductcompare/so-gia-mot-san-pham?var-search=${__data.fields.master_id}"
                   "&var-product=${__data.fields.master_id}&${__url_time_range}"}]})
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


MONEY = {"unit": "locale", "decimals": 0}
PLAT_CELL = {"cell": {"type": "color-text"}, "mappings": PLAT_MAPPING}
# Âm (giảm) xanh dương, dương (tăng) đỏ
SIGNED_PCT = {"unit": "percent", "decimals": 1, "cell": {"type": "color-text"},
              "thresholds": steps(("#5794F2", None), ("text", 0), ("#F2495C", 0.001))}


def table(title, sql, columns, desc=""):
    return {"type": "table", "title": title, "description": desc, "datasource": DS, "targets": [target(sql, 1)],
            "fieldConfig": {"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"},
                                                    "filterable": True, "inspect": False},
                                         "color": {"mode": "thresholds"}, "thresholds": NEUTRAL},
                            "overrides": columns},
            "options": {"showHeader": True, "cellHeight": "sm",
                        "footer": {"show": False, "reducer": ["sum"], "fields": ""}, "sortBy": []}}


# ---------------------------------------------------------------- biến

def custom_var(name, label, options, default=None, multi=True):
    """options: [(text, value)]. default None = All."""
    v = {"name": name, "label": label, "type": "custom", "multi": multi, "includeAll": multi, "hide": 0,
         "query": ",".join(f"{t} : {val}" for t, val in options), "options": []}
    if multi:
        v["allValue"] = "'__all'"
    if default is None:
        v["current"] = {"selected": True, "text": ["All"], "value": ["$__all"]}
    else:
        text = next(t for t, val in options if val == default)
        v["current"] = {"selected": True, "text": text, "value": default}
    return v


def query_var(name, label, sql, multi=True, all_=True):
    v = {"name": name, "label": label, "type": "query", "datasource": DS,
         "query": {"rawSql": q(sql), "editorType": "sql", "refId": f"Var{name}"}, "definition": q(sql),
         "refresh": 1, "sort": 0, "multi": multi, "includeAll": all_, "hide": 0, "options": [], "regex": ""}
    if all_:
        v["allValue"] = "'__all'"
        v["current"] = {"selected": True, "text": ["All"], "value": ["$__all"]}
    else:
        v["current"] = {}
    return v


V_PLATFORM = custom_var("platform", "Sàn", [(p[1], p[0]) for p in PLATFORMS])
# Hai cột: giá trị (mã) và chữ hiển thị (tiếng Việt)
V_CATEGORY = query_var("category", "Danh mục",
                       "SELECT category, " + cat("category") + " FROM (SELECT DISTINCT category FROM "
                       "bigdata.price_batch_daily WHERE category != '') ORDER BY category")
V_BRAND = query_var("brand", "Thương hiệu",
                    "SELECT b FROM (SELECT ifNull(brand, 'unknown') AS b, count() AS n FROM bigdata.price_batch_daily "
                    "WHERE @F_CAT@ GROUP BY b) ORDER BY n DESC")
# Phụ kiện vài trăm nghìn chiếm 2/3 số sản phẩm và chênh % rất cao; mặc định chỉ xét hàng từ 1 triệu
V_MIN_PRICE = custom_var("min_price", "Giá sản phẩm",
                         [("Mọi mức giá", "0"), ("Từ 1 triệu", "1000000"), ("Từ 5 triệu", "5000000"),
                          ("Từ 10 triệu", "10000000")], default="1000000", multi=False)


def dashboard(uid, title, desc, page, variables, time_from):
    return {"uid": uid, "title": title, "description": desc, "tags": ["bigdata"], "id": None, "version": 1,
            "schemaVersion": 40, "editable": True, "graphTooltip": 1, "timezone": "browser",
            "time": {"from": time_from, "to": "now"}, "refresh": "1m",
            "timepicker": {"refresh_intervals": ["30s", "1m", "5m", "15m", "1h"]},
            "fiscalYearStartMonth": 0, "liveNow": False, "weekStart": "",
            "annotations": {"list": [{"builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"},
                                      "enable": True, "hide": True, "iconColor": "rgba(0, 211, 255, 1)",
                                      "name": "Annotations & Alerts", "type": "dashboard"}]},
            "links": [{"title": "Trang khác", "type": "dashboards", "tags": ["bigdata"], "asDropdown": False,
                       "includeVars": False, "keepTime": True, "targetBlank": False, "icon": "external link"}],
            "templating": {"list": variables}, "panels": page.panels}


# ================================================================ 1. Tổng quan thị trường

def page_overview():
    pg = Page()
    spread_filter = "@F_CAT@ AND @F_BRAND@ AND @F_MASTER_PLAT@ AND price_min >= ${min_price}"
    pg.add(stat("Sản phẩm theo dõi",
                "SELECT uniqExact(product_key) FROM bigdata.price_serving WHERE $__dateFilter(date) AND @F_PLAT@ AND @F_PK@",
                desc="Số sản phẩm (product_key) có giá trong khoảng thời gian đang chọn."), 0, 0, 4, 4)
    pg.add(stat("Bán ở ≥ 2 sàn",
                "SELECT uniqExact(master_id) FROM bigdata.daily_price_spread WHERE $__dateFilter(date) AND @F_CAT@ "
                "AND @F_BRAND@ AND @F_MASTER_PLAT@",
                desc="Số sản phẩm đã ghép (cùng master_id) có giá ở từ 2 sàn trở lên trong cùng một ngày."), 4, 0, 4, 4)
    pg.add(stat("Lượt ghi nhận giá",
                "SELECT sum(n_obs) FROM bigdata.price_serving WHERE $__dateFilter(date) AND @F_PLAT@ AND @F_PK@",
                desc="Tổng số lần crawler ghi nhận giá (batch + realtime)."), 8, 0, 4, 4)
    pg.add(stat("Cảnh báo giá",
                "SELECT count() FROM bigdata.price_alerts FINAL WHERE @RT@ AND status != 'false_positive' AND "
                "$__dateFilter(date) AND @F_PLAT@ AND @F_PK@",
                desc="Cảnh báo của speed layer trong khoảng đang chọn, đã bỏ các cảnh báo bị đối soát là báo nhầm.",
                thresholds=steps(("text", None), ("orange", 1))), 12, 0, 4, 4)
    pg.add(stat("Chênh giá TB",
                "SELECT avg(spread_pct) FROM bigdata.daily_price_spread WHERE @LATEST_SPREAD_DAY@ AND " + spread_filter,
                unit="percent", decimals=1,
                desc="Trung bình (giá cao nhất − thấp nhất) / thấp nhất của các sản phẩm bán ở ≥ 2 sàn, "
                     "ngày batch gần nhất, theo bộ lọc giá sản phẩm."), 16, 0, 4, 4)
    pg.add(stat("Dữ liệu mới nhất",
                "SELECT formatDateTime(max(event_time), '%H:%i %d/%m/%Y', 'Asia/Ho_Chi_Minh') FROM "
                "bigdata.price_realtime WHERE @RT@",
                unit="none", text=True, desc="Thời điểm (giờ VN) của sự kiện giá mới nhất speed layer nhận được."),
           20, 0, 4, 4)

    pg.add(table("Top 20 sản phẩm chênh giá nhiều nhất giữa các sàn (ngày batch gần nhất) · bấm tên để so giá",
                 "SELECT master_id, name, " + cat("category") + " AS category, n_platforms, price_min, "
                 + plat("cheapest_platform") + " AS cheapest, price_max, " + plat("priciest_platform")
                 + " AS priciest, price_max - price_min AS diff, round(spread_pct, 1) AS spread "
                 "FROM bigdata.daily_price_spread WHERE @LATEST_SPREAD_DAY@ AND " + spread_filter
                 + " ORDER BY spread_pct DESC LIMIT 20",
                 [col("master_id", hidden=True),
                  col("name", "Sản phẩm", width=380, link=True),
                  col("category", "Danh mục", width=120),
                  col("n_platforms", "Số sàn", width=70),
                  col("price_min", "Giá thấp nhất (₫)", **MONEY),
                  col("cheapest", "Sàn rẻ nhất", **PLAT_CELL),
                  col("price_max", "Giá cao nhất (₫)", **MONEY),
                  col("priciest", "Sàn đắt nhất", **PLAT_CELL),
                  col("diff", "Chênh (₫)", **MONEY),
                  col("spread", "Chênh (%)", unit="percent", decimals=1, minmax=(0, 80),
                      cell={"type": "gauge", "mode": "basic", "valueDisplayMode": "text"},
                      color={"mode": "continuous-GrYlRd"})],
                 desc="Lọc theo 'Giá sản phẩm' ở đầu trang (mặc định từ 1 triệu) để không bị phụ kiện rẻ chiếm hết."),
           0, 4, 24, 11)

    pg.add(timeseries("Chênh giá giữa các sàn theo ngày",
                      "SELECT toDateTime(date) AS time, avg(spread_pct) AS `Trung bình`, median(spread_pct) AS `Trung vị` "
                      "FROM bigdata.daily_price_spread WHERE $__dateFilter(date) AND " + spread_filter
                      + " GROUP BY time ORDER BY time",
                      unit="percent", gap=GAP_DAILY, soft_min=0, points="always",
                      desc="Mức chênh giữa sàn rẻ nhất và đắt nhất, tính trên các sản phẩm bán ở ≥ 2 sàn. "
                           "Khoảng trống là những ngày máy tắt."), 0, 15, 12, 9)
    pg.add(barchart("Giá trung vị theo danh mục và sàn (ngày batch gần nhất, thang log)",
                    "SELECT " + cat("category") + " AS `Danh mục`, "
                    + ", ".join(f"if(countIf(platform = '{k}') > 0, medianIf(price_median, platform = '{k}'), NULL) AS `{n}`"
                                for k, n, _ in PLATFORMS)
                    + " FROM bigdata.price_batch_daily WHERE date = (SELECT max(date) FROM bigdata.price_batch_daily "
                      "WHERE $__dateFilter(date)) AND @F_PLAT@ AND @F_CAT@ AND @F_BRAND@ "
                      "GROUP BY category ORDER BY median(price_median) DESC",
                    log=True, overrides=PLAT_COLORS,
                    desc="So giá cùng danh mục giữa các sàn. Thang log vì laptop và phụ kiện chênh nhau hàng trăm lần."),
           12, 15, 12, 9)
    pg.add(barchart("Số sản phẩm theo danh mục và sàn",
                    "SELECT " + cat("category") + " AS `Danh mục`, "
                    + ", ".join(f"uniqExactIf(product_key, platform = '{k}') AS `{n}`" for k, n, _ in PLATFORMS)
                    + " FROM bigdata.price_batch_daily WHERE $__dateFilter(date) AND @F_PLAT@ AND @F_CAT@ AND @F_BRAND@ "
                      "GROUP BY category ORDER BY uniqExact(product_key) DESC",
                    stack=True, overrides=PLAT_COLORS), 0, 24, 12, 9)
    pg.add(timeseries("Số sản phẩm có giá mỗi ngày, theo sàn",
                      "SELECT toDateTime(date) AS time, @PLAT@ AS san, uniqExact(product_key) AS n "
                      "FROM bigdata.price_serving WHERE $__dateFilter(date) AND @F_PLAT@ AND @F_PK@ "
                      "GROUP BY time, san ORDER BY time",
                      style="bars", stack=True, label="san", overrides=PLAT_COLORS,
                      desc="Ngày không có cột là ngày máy tắt; cột thấp là ngày crawler chạy không trọn."), 12, 24, 12, 9)
    return dashboard("dg79ss4f779q8d", "1. Tổng quan thị trường",
                     "Bức tranh chung về giá trên 5 sàn: độ phủ, chênh giá giữa sàn, giá theo danh mục.",
                     pg, [V_PLATFORM, V_CATEGORY, V_BRAND, V_MIN_PRICE], DATA_START)


# ================================================================ 2. So giá một sản phẩm

def page_product():
    pg = Page()
    pg.add(stat("Số sàn", "SELECT count() FROM @LATEST@", desc="Số sàn có giá sản phẩm này trong khoảng đang chọn."),
           0, 0, 3, 4)
    pg.add(stat("Giá thấp nhất (₫)", "SELECT min(price) FROM @LATEST@",
                desc="Giá ngày gần nhất của từng sàn, lấy sàn rẻ nhất."), 3, 0, 5, 4)
    pg.add(stat("Sàn rẻ nhất",
                "SELECT " + plat("argMin(platform, price)") + " FROM @LATEST@",
                unit="none", text=True, mappings=PLAT_MAPPING), 8, 0, 4, 4)
    pg.add(stat("Giá cao nhất (₫)", "SELECT max(price) FROM @LATEST@"), 12, 0, 5, 4)
    pg.add(stat("Chênh lệch", "SELECT (max(price) - min(price)) / min(price) * 100 FROM @LATEST@",
                unit="percent", decimals=1, desc="(Giá cao nhất − thấp nhất) / thấp nhất, theo giá mới nhất mỗi sàn."),
           17, 0, 4, 4)
    pg.add(stat("Cảnh báo",
                "SELECT count() FROM bigdata.price_alerts FINAL WHERE master_id = ${product:sqlstring} AND @RT@ "
                "AND $__dateFilter(date) AND status != 'false_positive'",
                thresholds=steps(("green", None), ("orange", 1)),
                desc="Cảnh báo của speed layer cho sản phẩm này (bỏ báo nhầm)."), 21, 0, 3, 4)

    pg.add(timeseries("Giá theo ngày ở từng sàn · ${product:text}",
                      "SELECT toDateTime(date) AS time, @PLAT@ AS san, min(price_median) AS price "
                      "FROM bigdata.price_serving WHERE master_id = ${product:sqlstring} AND $__dateFilter(date) "
                      "GROUP BY time, san ORDER BY time",
                      label="san", overrides=PLAT_COLORS, gap=GAP_DAILY, step=True, points="always",
                      desc="Giá trung vị trong ngày (SKU rẻ nhất của sản phẩm ở mỗi sàn). Ngày đã dựng batch lấy từ "
                           "Gold, ngày gần đây lấy từ speed layer. Khoảng trống là những ngày máy tắt."), 0, 4, 24, 10)
    pg.add(timeseries("Đắt hơn sàn rẻ nhất cùng ngày",
                      "SELECT toDateTime(date) AS time, san, (p / min(p) OVER (PARTITION BY date) - 1) * 100 AS pct "
                      "FROM (SELECT date, @PLAT@ AS san, min(price_median) AS p FROM bigdata.price_serving "
                      "WHERE master_id = ${product:sqlstring} AND $__dateFilter(date) AND price_median > 0 "
                      "GROUP BY date, san) ORDER BY time",
                      unit="percent", label="san", overrides=PLAT_COLORS, gap=GAP_DAILY, step=True, soft_min=0,
                      points="always",
                      desc="Mỗi ngày, sàn rẻ nhất nằm ở 0%; các sàn khác đắt hơn bao nhiêu phần trăm."), 0, 14, 12, 8)
    pg.add(table("Giá ở từng sàn trong khoảng đang chọn",
                 "SELECT @PLAT@ AS san, any(name) AS ten, argMax(p, date) AS gia_moi, min(p) AS thap_nhat, "
                 "max(p) AS cao_nhat, max(date) AS ngay FROM (SELECT platform, date, any(name) AS name, "
                 "min(price_last) AS p FROM bigdata.price_serving WHERE master_id = ${product:sqlstring} AND "
                 "$__dateFilter(date) GROUP BY platform, date) GROUP BY platform ORDER BY gia_moi",
                 [col("san", "Sàn", width=110, **PLAT_CELL),
                  col("ten", "Tên trên sàn", width=280),
                  col("gia_moi", "Giá mới nhất (₫)", **MONEY),
                  col("thap_nhat", "Thấp nhất (₫)", **MONEY),
                  col("cao_nhat", "Cao nhất (₫)", **MONEY),
                  col("ngay", "Ngày có giá cuối")]), 12, 14, 12, 8)
    pg.add(timeseries("Giá từng lần crawl (speed layer)",
                      "SELECT event_time AS time, @PLAT@ AS san, min(price_current) AS price FROM bigdata.price_realtime "
                      "WHERE master_id = ${product:sqlstring} AND @RT@ AND $__timeFilter(event_time) "
                      "GROUP BY time, san ORDER BY time",
                      label="san", overrides=PLAT_COLORS, gap=GAP_CRAWL, step=True,
                      desc="Mỗi điểm là một lần crawler ghi nhận giá. Speed layer có dữ liệu từ 4/12."), 0, 22, 24, 8)
    pg.add(table("Cảnh báo của sản phẩm này",
                 "SELECT alert_time, @PLAT@ AS san, price_current, baseline_median, "
                 "arrayStringConcat(arrayMap(x -> " + rule_name("x") + ", splitByChar(',', anomaly_reason)), ', ') AS luat, "
                 "status FROM bigdata.price_alerts FINAL WHERE master_id = ${product:sqlstring} AND @RT@ AND "
                 "$__dateFilter(date) ORDER BY alert_time DESC LIMIT 100",
                 [col("alert_time", "Thời gian"),
                  col("san", "Sàn", **PLAT_CELL),
                  col("price_current", "Giá lúc báo (₫)", **MONEY),
                  col("baseline_median", "Giá trung vị (₫)", **MONEY),
                  col("luat", "Luật"),
                  col("status", "Trạng thái", mappings=STATUS_MAPPING,
                      cell={"type": "color-background", "mode": "basic"})]), 0, 30, 24, 6)

    v_search = {"name": "search", "label": "Tìm sản phẩm (tên hoặc mã)", "type": "textbox",
                "query": "iPhone 17 Pro Max", "hide": 0,
                "current": {"text": "iPhone 17 Pro Max", "value": "iPhone 17 Pro Max"},
                "options": [{"selected": True, "text": "iPhone 17 Pro Max", "value": "iPhone 17 Pro Max"}]}
    v_product = query_var("product", "Sản phẩm",
                          "SELECT master_id, concat(argMax(name, n_obs), '  ·  ', toString(uniqExact(platform)), ' sàn') "
                          "FROM bigdata.price_batch_daily WHERE master_id IS NOT NULL AND (${search:sqlstring} = '' OR "
                          "master_id = ${search:sqlstring} OR positionCaseInsensitiveUTF8(name, ${search:sqlstring}) > 0) "
                          "GROUP BY master_id ORDER BY uniqExact(platform) DESC, sum(n_obs) DESC LIMIT 200",
                          multi=False, all_=False)
    return dashboard("bdproductcompare", "2. So giá một sản phẩm",
                     "Gõ tên sản phẩm, chọn một sản phẩm đã ghép giữa các sàn để xem giá ở từng sàn theo thời gian.",
                     pg, [v_search, v_product], DATA_START)


# ================================================================ 3. Cảnh báo và biến động giá

def page_alerts():
    pg = Page()
    base = "FROM bigdata.price_alerts FINAL WHERE @RT@ AND $__dateFilter(date) AND @F_PLAT@ AND @F_PK@"
    pg.add(stat("Cảnh báo", "SELECT count() " + base), 0, 0, 4, 4)
    pg.add(stat("Đã xác nhận", "SELECT countIf(status = 'confirmed') " + base, thresholds=steps(("red", None)),
                desc="Đối soát ban đêm (verify_alerts) chấm lại bằng dữ liệu batch và vẫn thấy vi phạm."), 4, 0, 4, 4)
    pg.add(stat("Báo nhầm", "SELECT countIf(status = 'false_positive') " + base, thresholds=steps(("green", None)),
                desc="Đối soát ban đêm chấm lại và không còn thấy vi phạm."), 8, 0, 4, 4)
    pg.add(stat("Chờ đối soát", "SELECT countIf(status = 'new') " + base, thresholds=steps(("orange", None)),
                desc="Cảnh báo chưa qua đối soát ban đêm (cần cụm batch chạy)."), 12, 0, 4, 4)
    pg.add(stat("Tỉ lệ xác nhận",
                "SELECT countIf(status = 'confirmed') * 100 / nullIf(countIf(status != 'new'), 0) " + base,
                unit="percent", decimals=1, desc="Trong số cảnh báo đã đối soát, bao nhiêu % được xác nhận."),
           16, 0, 4, 4)
    pg.add(stat("Sản phẩm bị cảnh báo", "SELECT uniqExact(product_key) " + base), 20, 0, 4, 4)

    pg.add(timeseries("Cảnh báo theo ngày, theo luật",
                      "SELECT toDateTime(date) AS time, " + rule_name("r") + " AS luat, count() AS n "
                      "FROM bigdata.price_alerts FINAL ARRAY JOIN splitByChar(',', anomaly_reason) AS r "
                      "WHERE @RT@ AND $__dateFilter(date) AND @F_PLAT@ AND @F_PK@ GROUP BY time, luat ORDER BY time",
                      style="bars", stack=True, label="luat", overrides=RULE_COLORS,
                      desc="Một cảnh báo có thể vi phạm nhiều luật nên tổng cột có thể lớn hơn số cảnh báo."),
           0, 4, 12, 9)
    pg.add(barchart("Cảnh báo theo sàn và luật",
                    "SELECT @PLAT@ AS `Sàn`, "
                    + ", ".join(f"countIf(has(r, '{k}')) AS `{n}`" for k, n, _ in RULES)
                    + " FROM (SELECT platform, splitByChar(',', anomaly_reason) AS r " + base
                    + ") GROUP BY platform ORDER BY count() DESC",
                    stack=True, overrides=RULE_COLORS), 12, 4, 12, 9)
    pg.add(table("Chi tiết cảnh báo (mới nhất trước) · bấm tên để so giá",
                 "SELECT alert_time, @PLAT@ AS san, name_raw, master_id, price_current, baseline_median, "
                 "(price_current - baseline_median) / baseline_median * 100 AS lech, market_median, "
                 "arrayStringConcat(arrayMap(x -> " + rule_name("x") + ", splitByChar(',', anomaly_reason)), ', ') AS luat, "
                 "anomaly_score, status " + base + " ORDER BY alert_time DESC LIMIT 500",
                 [col("master_id", hidden=True),
                  col("alert_time", "Thời gian", width=160),
                  col("san", "Sàn", width=100, **PLAT_CELL),
                  col("name_raw", "Sản phẩm", width=360, link=True),
                  col("price_current", "Giá lúc báo (₫)", **MONEY),
                  col("baseline_median", "Giá trung vị (₫)", **MONEY),
                  col("lech", "Lệch so với trung vị", **SIGNED_PCT),
                  col("market_median", "Giá sàn khác (₫)", **MONEY),
                  col("luat", "Luật", width=200),
                  col("anomaly_score", "Điểm", decimals=2, minmax=(0, 1),
                      cell={"type": "gauge", "mode": "basic", "valueDisplayMode": "text"},
                      color={"mode": "continuous-GrYlRd"}),
                  col("status", "Trạng thái", width=120, mappings=STATUS_MAPPING,
                      cell={"type": "color-background", "mode": "basic"})]), 0, 13, 24, 12)

    def movers(order, title, desc=""):
        sql = ("SELECT product_key, any(master_id) AS master_id, " + plat("any(platform)") + " AS san, "
               "argMax(name, date) AS ten, argMin(p, date) AS gia_dau, argMax(p, date) AS gia_cuoi, "
               "(gia_cuoi - gia_dau) / gia_dau * 100 AS doi, min(date) AS tu, max(date) AS den "
               "FROM (SELECT platform, product_key, sku_id, date, any(master_id) AS master_id, any(name) AS name, "
               "min(price_last) AS p FROM bigdata.price_serving WHERE $__dateFilter(date) AND @F_PLAT@ AND @F_PK@ "
               "GROUP BY platform, product_key, sku_id, date) "
               "GROUP BY product_key, sku_id HAVING count() >= 2 AND gia_dau > 0 AND greatest(gia_dau, gia_cuoi) >= ${min_price} "
               f"ORDER BY doi {order} LIMIT 20")
        return table(title, sql,
                     [col("product_key", hidden=True), col("master_id", hidden=True),
                      col("san", "Sàn", width=100, **PLAT_CELL),
                      col("ten", "Sản phẩm", width=330, link=True),
                      col("gia_dau", "Giá đầu (₫)", **MONEY),
                      col("gia_cuoi", "Giá cuối (₫)", **MONEY),
                      col("doi", "Thay đổi", **SIGNED_PCT),
                      col("tu", "Từ ngày"), col("den", "Đến ngày")], desc=desc)

    pg.add(movers("ASC", "Giảm giá mạnh nhất trong khoảng đang chọn",
                  "So giá (SKU) ngày đầu và ngày cuối có giá trong khoảng thời gian đang chọn, "
                  "theo bộ lọc 'Giá sản phẩm'."), 0, 25, 12, 10)
    pg.add(movers("DESC", "Tăng giá mạnh nhất trong khoảng đang chọn"), 12, 25, 12, 10)
    return dashboard("ag79ryi9lw2yob", "3. Cảnh báo và biến động giá",
                     "Cảnh báo của speed layer, kết quả đối soát ban đêm, và sản phẩm biến động giá mạnh.",
                     pg, [V_PLATFORM, V_CATEGORY, V_BRAND, V_MIN_PRICE], ALERTS_START)


# ================================================================ 4. Sức khoẻ hệ thống

def page_health():
    pg = Page()
    base = "FROM bigdata.price_realtime WHERE @RT@ AND @F_PLAT@"
    pg.add(stat("Sự kiện đã xử lý", "SELECT uniqExact(event_id) " + base + " AND $__timeFilter(event_time)",
                desc="Số sự kiện giá speed layer ghi vào ClickHouse trong khoảng đang chọn (bỏ sự kiện test)."),
           0, 0, 4, 4)
    latency = steps(("green", None), ("orange", 60), ("red", 300))
    pg.add(stat("Độ trễ p50", "SELECT quantile(0.5)(latency_sec) " + base + " AND $__timeFilter(event_time)",
                unit="s", decimals=1, thresholds=latency,
                desc="Từ lúc crawler lấy giá tới lúc speed layer ghi xong. Xanh: dưới 1 phút."), 4, 0, 4, 4)
    pg.add(stat("Độ trễ p95", "SELECT quantile(0.95)(latency_sec) " + base + " AND $__timeFilter(event_time)",
                unit="s", decimals=1, thresholds=latency), 8, 0, 4, 4)
    pg.add(stat("Sự kiện cuối cách đây", "SELECT dateDiff('minute', max(event_time), now()) " + base,
                unit="m", thresholds=steps(("green", None), ("orange", 60), ("red", 180)),
                desc="Xanh: dưới 1 giờ. Đỏ: hơn 3 giờ không có sự kiện mới (crawler, Kafka hoặc speed layer đang tắt)."),
           12, 0, 4, 4)
    pg.add(stat("Batch dựng tới ngày",
                "SELECT formatDateTime(batch_last_date, '%d/%m/%Y') FROM bigdata.serving_cutoff FINAL "
                "WHERE view_name = 'price'",
                unit="none", text=True,
                desc="Ngày UTC cuối cùng đã có trong batch view (Gold). Từ ngày sau đó, dashboard lấy dữ liệu "
                     "của speed layer."), 16, 0, 4, 4)
    pg.add(stat("Tỉ lệ bất thường", "SELECT avg(is_anomaly) * 100 " + base + " AND $__timeFilter(event_time)",
                unit="percent", decimals=2, desc="Phần trăm sự kiện vi phạm ít nhất một luật."), 20, 0, 4, 4)

    pg.add(table("Độ tươi dữ liệu theo sàn",
                 "SELECT @PLAT@ AS san, max(event_time) AS lan_cuoi, dateDiff('minute', max(event_time), now()) AS phut, "
                 "countIf(event_time >= now() - INTERVAL 1 HOUR) AS ev_1h " + base + " GROUP BY platform ORDER BY san",
                 [col("san", "Sàn", **PLAT_CELL),
                  col("lan_cuoi", "Sự kiện cuối"),
                  col("phut", "Cách đây", unit="m", thresholds=steps(("green", None), ("orange", 60), ("red", 180)),
                      cell={"type": "color-background", "mode": "basic"}),
                  col("ev_1h", "Sự kiện 1 giờ qua")]), 0, 4, 9, 8)
    pg.add(timeseries("Sự kiện theo thời gian, theo sàn",
                      "SELECT $__timeInterval(event_time) AS time, @PLAT@ AS san, count() AS n " + base
                      + " AND $__timeFilter(event_time) GROUP BY time, san ORDER BY time",
                      style="bars", stack=True, label="san", overrides=PLAT_COLORS, interval="1h",
                      desc="Mỗi cột là một giờ (hoặc dài hơn khi xem khoảng rộng)."), 9, 4, 15, 8)
    pg.add(timeseries("Độ trễ xử lý p50 / p95",
                      "SELECT $__timeInterval(event_time) AS time, quantile(0.5)(latency_sec) AS p50, "
                      "quantile(0.95)(latency_sec) AS p95 " + base + " AND $__timeFilter(event_time) "
                      "GROUP BY time ORDER BY time",
                      unit="s", soft_min=0, gap=GAP_CRAWL, interval="15m",
                      overrides=color_by_name([("p50", "#73BF69"), ("p95", "#FF9830")])), 0, 12, 12, 8)
    pg.add(timeseries("Sự kiện bất thường theo thời gian",
                      "SELECT $__timeInterval(event_time) AS time, sum(is_anomaly) AS `Sự kiện bất thường` " + base
                      + " AND $__timeFilter(event_time) GROUP BY time ORDER BY time",
                      style="bars", interval="1h", overrides=color_by_name([("Sự kiện bất thường", "#F2495C")])),
           12, 12, 12, 8)
    return dashboard("dg79s9gp9olj4a", "4. Sức khoẻ hệ thống",
                     "Speed layer có đang nhận dữ liệu không, nhanh hay chậm, batch dựng tới đâu.",
                     pg, [V_PLATFORM], "now-24h")


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for d in (page_overview(), page_product(), page_alerts(), page_health()):
        path = OUT_DIR / f"{d['uid']}.json"
        path.write_text(json.dumps(d, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"{path}  {len(d['panels'])} panels")


if __name__ == "__main__":
    main()
