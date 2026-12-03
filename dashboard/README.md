# Dashboard Streamlit

app.py đọc latest.json, verify manifest/checksum/row count của hai CSV rồi hiển thị net sales, số đơn, tỷ lệ hủy/hoàn và bảng ngày/sản phẩm. Ngày tạo đơn dùng Asia/Bangkok. Tỷ lệ tổng lấy từ tổng tử/mẫu đã công bố; mẫu số 0 hiển thị dấu gạch.

```powershell
py -3.12 -m venv .venv-dashboard
.\.venv-dashboard\Scripts\python.exe -m pip install -e . -r dashboard/requirements.txt
$env:SHOPLAKE_ENV_FILE = ".env"
.\.venv-dashboard\Scripts\python.exe -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

Ứng dụng không query Trino hoặc tính doanh số từ entities. Lỗi pipeline trước promote giữ báo cáo trước. Sai checksum hiển thị lỗi, không hiển thị dữ liệu trộn. Có thể chạy bằng Compose theo README gốc.

Deployment Kubernetes ở `infra/k8s/dashboard.yaml` đọc namespace `enterprise1m` (1.000.000 đơn); port-forward `service/dashboard 8501:8501`. Bản 10.000 đơn ở `scale`, bản tiny ở `dev`. Host kết nối k3d dùng `SHOPLAKE_ENV_FILE=infra/.runtime/host.env` và cần S3 port-forward 8333; không dùng `.env` Compose cũ cho warehouse k3d. Bảng sản phẩm có tối đa 250 dòng/trang; báo cáo đã xác minh được cache tối đa 60 giây, nút làm mới xóa cache ngay.

Bộ lọc ngày nằm trong phần mở rộng. Doanh số được hiển thị trên một hàng riêng để không bị cắt khi xem cửa sổ hẹp. Tests dùng AppTest kiểm tra số liệu, bộ lọc rỗng và tình huống báo cáo lỗi; nghiệm thu còn đọc bộ CSV thật từ S3 và đối chiếu trên trình duyệt.
