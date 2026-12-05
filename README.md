# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

撤回与补发（撤回为终态）：

- `POST /api/dispatch/jobs/{id}/withdraw` 撤回投递并签发「投递撤回办理凭据」(`withdraw_token`)，同时作废其领取租约。已撤回记录不会再被 `/claim` 领取，重放原 `POST /jobs` 发起动作返回 409，不能复活为活动投递。
- 补发必须使用独立业务号，并在 `POST /jobs` 时携带 `reissue_of`（原申请编号）与 `withdraw_token`；凭据无效、指向未撤回/不存在的记录、复用原编号或重复补发均返回 409。可用 `GET /jobs?origin={原编号}` 或 `GET /jobs/reference/{编号}` 凭原申请找回唯一补发。
- 已撤回投递收到的外部成功回执（`ack`，可带平台确认号 `confirmation`）只登记为原尝试事实，状态保持「已撤回」；响应给出后续动作：凭回执核对修正版，或经 `POST /jobs/{id}/review` 转交复核人核对新旧内容关联。确认号原样保留且同路由幂等去重。
