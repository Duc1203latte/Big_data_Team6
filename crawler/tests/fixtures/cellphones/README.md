# Fixture CellphoneS

Mỗi file `.json` là một `RawResponse` (xem `common/schema.py`). Gọi tay ngày 2026-11-01 (5 request, User-Agent học thuật); phần danh sách gọi lại ngày 2026-11-21 khi CellphoneS đổi giao diện.

| File | Nguồn | Nội dung |
| --- | --- | --- |
| `listing_mobile.json` | Thật | Gọi lại ngày 2026-11-21 sau khi CellphoneS đổi giao diện (19/11): body là phản hồi API GraphQL `api.cellphones.com.vn/v2/graphql/query` (POST, `category_id` 3 = `mobile.html`, trang 1, 20 sản phẩm). Bản HTML cũ (20 thẻ `div.product-item`) không còn dùng |
| `category_page_excerpt.html` | Thật, **trích đoạn** | `https://cellphones.com.vn/mobile.html` ngày 2026-11-21: chỉ giữ đầu khối script có `pageData` (chứa `category_id`), đủ cho `category_id_from_html` |
| `detail_normal.json` | Thật, **trích phần dùng** | `https://cellphones.com.vn/iphone-18-pro.html`: chỉ giữ 2 khối JSON-LD (`BreadcrumbList`, `Product`) |
| `detail_out_of_stock_derived.json` | **Suy ra** | Từ `detail_normal`, đổi `offers.availability` thành `OutOfStock` |
| `detail_missing_fields_derived.json` | **Suy ra** | Từ `detail_normal`, bỏ `brand`, `aggregateRating`, `additionalProperty`, `offers.price` |

Trường `review` trong JSON-LD (có tên người viết review) đã bị xoá vì là dữ liệu cá nhân.
