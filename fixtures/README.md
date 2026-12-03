# Dữ liệu kiểm thử cố định

`tiny/B01.manifest.json`, B02 và B03 là ba lô chuẩn với 8 + 1 + 1 sự kiện,
net lần lượt 200.000 → 250.000 → 150.000 VND cho ngày tạo đơn 01/09/2026
theo Asia/Bangkok. Các đáp án tính tay nằm ở `expected.json`, độc lập với
generator và SQL.

Mỗi thư mục dưới `edge_cases/` phải chạy trong namespace riêng:

| Ca | Nguồn khởi đầu | Kết quả |
| --- | --- | --- |
| duplicate_event, old_version, same_version_same_content | tiny B01–B03 | Net giữ 150.000 |
| soft_delete_return | tiny B01–B03 | Net 250.000 |
| event_conflict, version_conflict | tiny B01–B03 | Premerge FAIL |
| changed_order_created, changed_sale_price, invalid_transition | tiny B01–B03 | Premerge FAIL |
| orphan, refund_cancelled, deleted_parent | tiny B01–B03 | Quality FAIL |
| multiple_returns | Trống | Gross 250.000, refund 200.000, net 50.000, tỷ lệ hoàn 100% |
| over_return | multiple_returns | Quality FAIL |
| pending_only | Trống | Tỷ lệ đơn hoàn NULL |
| timezone_boundary | Trống | Ngày tạo đơn 01/09 và 02/09 dù cùng ngày UTC |
| invalid_status | Trống | Schema validation FAIL trước Bronze |

`snapshot_return/S01` và S02 được dùng sau tiny B01/B02, **không nạp B03**:
cùng R1 chuyển requested v1 → refunded v2, net 250.000 → 150.000.

`build_fixtures.py` tái tạo dữ liệu định nghĩa bằng tay; nguồn khác byte dưới
cùng tên sẽ bị từ chối. Không sửa tiny để tạo ca lỗi.

```powershell
.\.venv\Scripts\python.exe fixtures/build_fixtures.py
.\.venv\Scripts\python.exe -m shoplake validate --manifest fixtures/tiny/B01.manifest.json
.\.venv\Scripts\python.exe -m shoplake generate --orders 10000 --days 30 --seed 42 --output data/generated
```
