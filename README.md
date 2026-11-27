# He Thong Tu Dong Hoa Check Hotmail & Phan Loai Dich Vu (TF_Hotmail Cluster)

He thong phan tan tu dong hoa 100% gom 3 cum server chay 24/7, dong bo du lieu qua Google Drive va quan ly tap trung khong gay nghen mang.

---

## 1. Tong Quan Kien Truc He Thong

```mermaid
graph TD
    subgraph GoogleDrive["Google Drive: Docker DataMail"]
        DataTho["DataTho/ (Nhan file txt tho)"]
        DataClean["DataClean/ (Domain da loc: hotmail, gmail...)"]
        DriveOutput["Output/ (Ket qua check & tokens.jsonl)"]
        ServicesFolder["Services/ (26 folder dich vu phan loai)"]
        ConfigFiles["Config: cluster_servers.json, proxies.txt, status.txt"]
    end

    subgraph ClientDockerNode["Server 1: Client Docker (Dieu Phoi & Drive Sync)"]
        W1["Loc mail tho & chia DataClean theo ngay (1000 dong/file)"]
        W2["Keep-alive & phan phat mail sang cluster node"]
        W3["Keo output, tong hop & dong bo len Drive Output"]
        W4["Cap nhat trang thai toan he thong vao status.txt"]
    end

    subgraph ClusterWorkers["Server 2: Cluster Worker Nodes (16 Nodes Render/VPS)"]
        Node1["Node 1 (:8080)"]
        Node2["Node 2 (:8080)"]
        NodeN["Node 16 (:8080)"]
    end

    subgraph CheckServiceNode["Server 3: Check Service Docker (Phan Loai Dich Vu)"]
        CS1["Giam sat Output/tokens.jsonl tren Drive"]
        CS2["Quet sau Microsoft Graph API (Inbox, Junk, Deleted, Archive)"]
        CS3["Phan loai 26 dich vu vao Services/{DichVu}/{DDMMYYYY}/"]
    end

    DataTho --> ClientDockerNode
    ClientDockerNode --> DataClean
    ClientDockerNode --> ClusterWorkers
    ClusterWorkers --> ClientDockerNode
    ClientDockerNode --> DriveOutput
    DriveOutput --> CheckServiceNode
    CheckServiceNode --> ServicesFolder
    ClientDockerNode <-->|"Danh thuc qua lai 60s"| CheckServiceNode
```

---

## 2. Setup Server 1: Cluster Worker Nodes (Check Hotmail Engine)

Server worker chiu trach nhiem nhan batch mail tu Client, su dung da luong de xac thuc Hotmail/Outlook, trich xuat token va xu ly loi.

### Trien khai tren Render (Web Service)
1. Tao Web Service moi tren Render tu repository.
2. Cau hinh moi truong:
   - **Environment**: Docker
   - **Dockerfile Path**: `Dockerfile`
   - **Docker Context**: `.`
   - Render tu dong cap phat bien moi truong `PORT` (mac dinh 8080).
3. Sau khi deploy thanh cong, Render se cap mot URL dang:
   `https://checkhotmailv2.onrender.com`
4. Co the tao nhieu node (vi du 16 node: `checkhotmailv2`, `checkhotmailv2-1`, ..., `checkhotmailv2-15-a3zd`).

### Trien khai bang Docker Compose (VPS hoac Local)
Chay truc tiep tai thu muc goc cua project:
```bash
docker compose up -d --build
```
File `docker-compose.yml` goc se khoi chay 2 node worker mac dinh tren cong `8080` va `8081`.

### Kiem tra trang thai worker:
```bash
curl http://localhost:8080/status
```
Ket qua tra ve JSON gom: `status`, `state`, `active_threads`, `total_accounts`, `output_counts`.

---

## 3. Setup Server 2: Client Docker (Dieu Phoi & Google Drive Sync)

Client Docker hoat dong nhu bo nao trung tam: giam sat Google Drive `DataTho`, loc email sach, phan chia domain, dieu phoi cac worker va dong bo ket qua.

### Buoc 1: Chuan bi xac thuc Google Drive API
1. Dat file `googleapi.json` (OAuth Client ID) vao thu muc `client_docker/config/googleapi.json`.
2. Chay script tao token xac thuc (chay 1 lan duy nhat tren may co trinh duyet):
```bash
python client_docker/auth_helper.py
```
3. Dang nhap tai khoan Google va xac nhan cap quyen. File `client_docker/config/token.json` se duoc tu dong sinh ra.

### Buoc 2: Khoi chay Client Docker bang Docker Compose
```bash
cd client_docker
docker compose up -d --build
```

### Trien khai len Render (Web Service 24/7):
- **Dockerfile Path**: `client_docker/Dockerfile`
- **Docker Context**: `client_docker`
- Container da tich hop san HTTP Health Check server tren cong `PORT` (8080) giup Render nhan dien trang thai Live va duy tri 24/7.

### Co che van hanh cua Client Docker:
- **Luong 1 (Watcher & Filter)**: Quet `DataTho` moi 15s. Loc tai khoan sieu nghiem ngat (loai bo mail 1 chu cai, emoji, pass placeholder). Chia mail sach vao `DataClean/{domain}/{DDMMYYYY}/` (gioi han 1.000 dong/file).
- **Luong 2 (Dispatcher)**: Ping giu ket noi 24/7 tat ca worker nodes. Phan phat batch mail sang node ranh voi pacing 0.5s chong nghen mang.
- **Luong 3 (Collector)**: Keo ket qua tu worker nodes, tong hop loai trung va day len `Output/{DDMMYYYY}/` va `Output/tokens.jsonl`.
- **Luong 4 (Status Monitor & Keep-Alive)**: Danh thuc `check_service` moi 60s va ghi trang thai cua toan bo 16 cluster nodes vao `status.txt` tren Drive voi co che chong ghi de (OCC).

---

## 4. Setup Server 3: Check Service Docker (Phan Loai 26 Dich Vu)

Check Service Docker chuyen trach quet sau cac email thanh cong trong `Output/tokens.jsonl` thong qua Microsoft Graph API de phan loai vao 26 dich vu khac nhau.

### 26 Dich vu ho tro nhan dien:
Facebook, Amazon, Walmart, TikTok, Instagram, PayPal, Twitter/X, Threads, Discord, eBay, Temu, Alibaba, Target, Best Buy, Rakuten, Steam, Epic Games, Riot Games, Proton Mail, Apple, ChatGPT, Claude, DeepSeek, Netflix, Uber, Costco.

### Buoc 1: Chuan bi file xac thuc
Sao chep file `googleapi.json` va `token.json` da tao o Buoc 3 vao thu muc `check_service/config/`:
- `check_service/config/googleapi.json`
- `check_service/config/token.json`

### Buoc 2: Khoi chay Check Service bang Docker Compose
```bash
cd check_service
docker compose up -d --build
```

### Trien khai len Render (Web Service 24/7):
- **Dockerfile Path**: `check_service/Dockerfile`
- **Docker Context**: `check_service`
- Tich hop HTTP Health Check tren cong 8080 cho Render.

### Co che van hanh:
- Quet phan trang tu dong `@odata.nextLink` tren ca 4 folder hop thu: `Inbox`, `Junk`, `DeletedItems`, `Archive`.
- Luu tai khoan phat hien vao `Services/{DichVu}/{DDMMYYYY}/` tren Drive (gioi han 1.000 dong/part).
- Xu ly theo tung micro-batch 5 tai khoan va nghi 0.5s chong rate limit Microsoft Graph va Google Drive API.
- Ap dung Optimistic Concurrency Control (OCC) kiem tra version truoc khi ghi de khong bao gio bi mat du lieu.

---

## 5. Cau Hinh Tap Trung Tren Google Drive (Folder Docker DataMail)

Toan bo cau hinh duoc dat tap trung tai thu muc goc **Docker DataMail** (`1GUOeImks08VSq2Q-dL_dth8R94ZSGB96`) tren Google Drive de tien quan ly tu xa:

1. **`cluster_servers.json`**: Danh sach URL tat ca cac node worker check Hotmail (vi du 16 node Render).
2. **`check_service.json`**: URL cua container check_service (de client_docker danh thuc dinh ky 60s).
3. **`client_docker.json`**: URL cua container client_docker (de check_service danh thuc dinh ky 60s).
4. **`proxies.txt`**: Danh sach proxy NordVPN cap cho cac node worker check.
5. **`status.txt`**: File theo doi trang thai realtime tong hop tu tat ca cac container va 16 cluster nodes.

---

## 6. Giao Dien Desktop & Web Manager (Tuy Chon)

Ngoai he thong Docker Daemon tu dong hoa 100%, project van giu nguyen 2 cong cu quan ly thu cong:

### Chay Desktop GUI (PyQt5):
```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r TF_Hotmail\requirements.txt
python -m TF_Hotmail
```

### Chay Web Manager:
```bash
python -m web.server
```
Truy cap `http://localhost:5000` de quan ly cluster, theo doi live va tai ket qua dang ZIP.

---

## 7. Ung Dung Khay He Thong (System Tray App)

Ung dung nam an duoi khay he thong Windows, giup giu client_docker luon online 24/7 va day du lieu truc tiep vao DataTho:

- **Khoi chay ung dung**:
```bash
pythonw app/main.py
```
- **Chuc nang**:
  - Click chuot trai vao icon tray: Mo popup dan danh sach email va nhan nut **Gui** de day file len thu muc `DataTho` tren Google Drive bat dau luong xu ly tu dong.
  - Chuot phai vao icon tray -> **Cai dat**: Cau hinh URL client_docker, kiem tra ket noi va tuy chon **Khoi dong cung Windows** qua Registry.
  - Luong ngam tu dong gui request danh thuc client_docker dinh ky moi 2 phut (120 giay).
- Chi tiet huong dan xem tai [doc/app/tray_app_guide.md](doc/app/tray_app_guide.md).
