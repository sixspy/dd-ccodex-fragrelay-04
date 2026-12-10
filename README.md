# FragRelay（46-fragrelay）

**所属领域**：系统与存储  
**子方向**：畸形字节流对抗编解码 — 应急 Mesh 通信行业  
**帧机理**：分片突发 + 齐套位图重装（非 TLV、非 COBS/SLIP、非定宽 XOR 梳）

## 产品页面

登录 · 突发片投喂 · 拼包预览 · 正式报文册 · 残片冷库 · 空口时延板

## 一键起栈（交付）

```bash
docker compose up -d --build
```

浏览器访问：<http://localhost:15011>  
默认操作员：`mesh01` / `mesh01`  
SQLite 路径：环境变量 `FRAGRELAY_DB`（默认 `data/fragrelay.sqlite`）

## 本地开发

```bash
pip install -r requirements.txt
set FRAGRELAY_DB=data/fragrelay.sqlite   # Windows
python -m uvicorn backend.fragrelay.app:app --reload --port 15011
pytest
```

## 主链路

1. 操作员登录 Mesh 控制台  
2. 向网关投喂分片（序号 + 总片数 + 载荷 + 校验和）  
3. 位图累计齐套后在《正式报文册》升册（种子演示会话 `MSG-SEED-001`）  
4. 超时残片进入《残片冷库》；空口样本记入《空口时延板》

## 重复片口径（fragrelay-04）

主链路：**重复片双计禁双写正式区**。口径锁定为**甲**：

- 同一序号再到达 → 主链路拒写（`status: duplicate`, `accepted: false`），回执可核验
- 正式区同一报文最多一笔；位图上同一序号只占一格
- 不采用乙：第二口不进残片冷库草稿，不做确认后再入册

同源台账 `GET /api/ledger/{session_key}`（页面「拼包预览」内展示）把三面摆在一起：

- 回执：已收回执 / 第二口拒收回执
- 正式区笔数
- 位图占格 / 已收序号 / 掩码实占

三面任一不一致即判 `fake_green`，不得算完成。

复现与核验：

```bash
pytest tests/test_cut04_duplicate.py          # 行为与并发回归
python -m tests.pressure_cut04               # 并发压测，须 ZERO_FAILURES
ROUNDS=200 python -m tests.pressure_cut04    # 加大轮次
POST /api/cuts/cut04 {"session_key":..., "seq_no":...}   # 走真实主链路复投
```

## 十五刀空桩

见根目录 `CUTS.md`；`POST /api/cuts/cut01` … `cut15` 默认返回 `pending`。

## 后端布局

`backend/fragrelay/`：`app.py`、`db.py`、`auth.py`、`seed.py`、`burst/`（`fragment.py`、`bitmap.py` + 15 cuts）、`mesh/`、`coldfrag/`、`airperf/`、`relay/`、`routes/`、`cut_registry.py`

## 端口与 compose

- 宿主机与容器均暴露 **15011**
- compose 将命名卷挂载到 `/app/data`，与 `FRAGRELAY_DB` 默认路径一致