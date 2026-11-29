# CaroServer Relay

Relay v1 ghép hai bản Caro Temple Plus qua mã phòng gồm 8 ký tự và chuyển
tiếp gói trận đấu. Máy chủ phòng trong game xử lý luật và trạng thái ván.

## Deploy từ GitHub lên Render

1. Đặt các file Go, `go.mod`, `go.sum` và `render.yaml` ở gốc repo
   `caro-relay`.
2. Mở Render Dashboard, chọn **New → Blueprint** và kết nối repo
   `caro-relay`. Blueprint chọn Web Service Go, gói Free và vùng Singapore.
   Xác nhận cấu hình rồi deploy.
3. Dùng tên miền được Render cấp. `https://<tên-service>.onrender.com/healthz`
   trả HTTP 200 khi Relay đã sẵn sàng. Địa chỉ nhập trong game là
   `wss://<tên-service>.onrender.com/relay`.
4. Trong game, cả hai vào **Chơi → Đấu qua Internet** và nhập cùng địa chỉ.
   Một người tạo phòng và gửi mã cho người còn lại.

Nếu tạo Web Service bằng tay, để trống **Root Directory** (repo chỉ chứa
relay). Chọn runtime Go, gói Free và điền cùng các giá trị trong
`render.yaml` cho Build Command, Start Command và Health Check Path.
Render xử lý TLS ở đầu vào công khai.

Render Free có thể ngủ khi không có lưu lượng. Bản game có hỗ trợ Render
thăm dò `/healthz` khi người chơi bấm tạo hoặc vào phòng. Relay giữ phòng
trong RAM, nên phòng sẽ đóng khi tiến trình khởi động lại. Xem
[giới hạn Render Free](https://render.com/docs/free).

## Chạy và kiểm tra trên máy

Cần Go 1.24 trở lên.

```sh
go test ./...
go build -mod=readonly -trimpath -o caroserver .
./caroserver
```

Relay mặc định nghe ở `127.0.0.1:8080`. Truy cập
`http://127.0.0.1:8080/healthz` để xem trạng thái. Thử giao thức bằng
`python test_relay.py ws://127.0.0.1:8080/relay` với thư viện
`websockets` của Python.

Xem `HUONG_DAN.txt` cho giao thức và tùy chọn chạy trên Windows.
