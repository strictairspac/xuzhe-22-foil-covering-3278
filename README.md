# 斑栖箔纸·防伪箔卷分切检索

基础设施 / 数据库 · 复合覆盖索引与顺序读取 · 小型纯后端服务

斑栖箔纸 12 人分切交货组按产线、验色和位号找箔卷。交货接口有时重复排序、有时回表，并列位号还会打乱留样顺序。班组登记交货查询合同，在拟真箔卷库对照索引，给数据库岗提交变更单。

## 模块

1. 箔卷分切样本库
2. 交货查询合同
3. 覆盖与排序计划核对
4. 候选索引变更单

## 核心机制

MySQL EXPLAIN 比较按序覆盖、非覆盖及晚置等级三种索引。Python 核验每个候选结果与独立排序一致，并按计划特征记录建议。

候选通过 FORCE INDEX 分别验证，计划行数为估计值。报告包含索引列数，生产采纳需另测写入开销。

### 并发试跑与超时保护

- 班组可并发提交多批试跑，登记照常写入、已登记批次随时可查，互不阻塞。
- 全局最多 `MAX_CONCURRENT_RUNS`（默认 2）个批次同时在跑，各占一条数据库连接；
  排队批次不占连接、不持锁。名额由数据库固定名额行（`run_slot_holders`）的行级锁
  在认领事务内串行分配，加锁顺序统一为 slot → run，高并发下不死锁、不突破上限。
- 每批开跑后最多试 `TRIAL_TIMEOUT_MS`（60 秒）。看门狗线程按 200ms 节拍巡检，
  超时即在 `KILL_GRACE_MS`（10 秒）宽限期内对该连接执行 `KILL QUERY`，
  工作线程的查询报错退出并立即腾出名额，其他批次不受影响。
- 运行状态在 `queued / running / succeeded / failed` 之外新增 `timed_out`。
  超时批次只落状态与原因、不写证据，因此不产出索引建议，导出接口对其返回 409。
- worker 崩溃重启时先 `reconcile` 名额台账（清理对应批次已终结或租约已过期的占用），
  排队批次随后自动恢复开跑，连接上限依然生效。

## 启动

```bash
cp .env.example .env
docker compose up --build -d --wait
docker compose exec -T backend python -m scripts.seed_demo
```

API 网关 `http://127.0.0.1:18261`。直接后端端口为 `19261`，数据库端口为 `17761`。
查看 `/health`、`/api/profile` 和 `/openapi.json`。各端口默认仅监听本地回环地址。

| 服务 | 职责 |
|---|---|
| gateway | NGINX API 反向代理 |
| backend | Python 3.11、FastAPI、Pydantic、SQLAlchemy |
| worker | SQL 持久队列、业务执行和运行证据 |
| db | MySQL 8.0 / 输入、任务、证据和审计 |
| redis | Worker 心跳与依赖健康 |

## 演示权限

三个账户共用本地演示密码 `Xuzhe-lab-2026`。关闭 `SEED_DEMO` 后启动时跳过演示种子。
如需接入其他客户端，使用实际配置覆盖示例签名密钥及数据库口令。

| 账户 | 能力 |
|---|---|
| `viewer@demo.local` | 读取输入、任务和下载已完成证据 |
| `operator@demo.local` | 读取并提交输入和执行任务 |
| `admin@demo.local` | 以上权限及读取审计记录 |

## 业务交班剧本

1. 访问 `http://127.0.0.1:18261/health`，确认数据库与 worker 就绪。
2. POST `/api/auth/login` 取得操作员 JWT。随后的鉴权请求使用 `Authorization: Bearer <access_token>`。
3. GET `/api/batches` 获取交班样本 ID，再 GET `/api/batches/{id}` 读取输入和校验和。
4. POST `/api/batches` 保存这次交班快照，请求示例如下。
5. POST `/api/runs` 携带 `{"input_id":"<新批次 ID>"}` 创建后台执行。
6. GET `/api/runs/{id}` 直到状态为 `succeeded`。用 2,400 卷试切样本跑合同 F-A 与 F-B。F-A 先核对序位并列时的卷号排序，再将覆盖索引推荐和范围估算交给数据库岗。
7. GET `/api/runs/{id}/export` 下载 JSON。管理员可以从 `/api/audit` 查到创建、排队和完成记录。

```json
{
  "label": "交班验证",
  "data": {
    "roll_count": 2400,
    "lookups": [
      {
        "code": "F-A",
        "machine": 1,
        "grade": 1,
        "tick_from": 12,
        "tick_through": 48,
        "take": 5
      },
      {
        "code": "F-B",
        "machine": 4,
        "grade": 3,
        "tick_from": 30,
        "tick_through": 90,
        "take": 4
      }
    ]
  }
}
```

## 目录与配置

- `backend/src/domain/` 包含业务规格、输入、样本和机制实现。
- `backend/src/routes/`、`services/`、`repositories/` 对应接口、执行和存取。
- `backend/src/models.py` 定义用户、批次、任务、运行证据与审计表。
- `backend/src/constants.py` 和 OpenAPI 定义角色与运行状态。任务状态依次为 queued、running、succeeded、failed 或 timed_out（超时）。
- `.env.example` 包含回环端口、数据库驱动、Redis 地址、JWT 与 seed 配置。
- 开发时可以用 `docker compose up -d --build backend worker` 单独迭代 Python 服务。BI 或其他下游可读取导出的 JSON。
- 停止并清除本次演示数据使用 `docker compose down -v --remove-orphans`。

## 许可证

本批项目使用 MIT License，见 LICENSE。
