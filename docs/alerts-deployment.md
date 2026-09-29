# 飞书监控告警（独立服务）

旧的 `src/index.js` 录音机器人及 npm start 不变。本次云端只运行 `src/alert-server.js`，不会订阅飞书群事件，不会与本机机器人重复消费录音。原代码一并保存到服务器，但原录音入口依赖本地 Codex、浏览器和资料目录，未在服务器启动。

## 使用

- 测试页：https://juanjuanshare.vip/beauty/admin/alert-test
- 先登录现有 Admin Portal（owner/admin），再打开测试页；manager 无权发送。
- 点击发送测试告警会向指定群发一条明确标为测试的消息；不制造监控假数据、不改阈值。
- 页面查看最近30条通知的等待、发送中、已发送、失败状态。飞书返回 message_id 后才标记已发送，不代表群成员已阅读。
- 监控看板的告警规则继续控制真实告警；异常开始和真实恢复各发送一次，不每分钟刷屏。样本不足不发恢复通知。
- 标题明确指标，如「登录成功率异常」；正文给出成功/失败样本、当前与基线成功率、具体触发阈值、统计窗口和排查入口。
- 每条消息 @ 群主（查询当前 owner_id，缓存10分钟）及 `FEISHU_ALERT_MENTION_IDS` 中配置的已确认 Chris open_id；去重，不 @ 所有人。测试消息也验证 @。群成员读取需要 `im:chat:readonly` 或 `im:chat`，不能仅凭显示名猜测 ID。配置为空时仅 @ 群主。
- 管理后台改为60天登录并持久保存在浏览器 localStorage，测试页同步读取；退出后下次请求立即停止使用旧凭据。

## 首次部署

前提：CRM 已应用 ai4beauty 中 ADR 0028 的接口与通知表代码；Node >=18（建议维护中的 LTS）；Nginx 包含 `/etc/nginx/juan-products/live/*.conf`。

```sh
# 本机 .env 已有原机器人的 FEISHU_APP_ID/FEISHU_APP_SECRET。
# 只通过 SSH stdin 传这两项，不传整份 .env；不打印凭据。
SSH_KEY=/absolute/path/to/deploy_key CONFIGURE_ALERTS=1 STAGE_ONLY=1 npm run alerts:deploy
# 使用 ai4beauty/server/scripts/deploy.sh live 正常发布 CRM；会启用新共享密钥。
SSH_KEY=/absolute/path/to/deploy_key npm run alerts:deploy
```

后续只更新告警机器人运行最后一行即可，不重启 CRM。不要在 shell 开启 `set -x`。密钥自动生成并同时保存到两项服务的 root-only 配置，不进 Git 或前端。

固定部署位置：`/opt/products/feishu-ai-coach/live/releases/<version>`；`current` 指向生效版本。
独立账户 `feishu-alerts`，独立 systemd 单元 `feishu-alerts.service`，仅监听 `127.0.0.1:3235`。只给3个静态路径配置 Nginx，不修改其他产品路由。192MB 内存和30% CPU上限，自动重启。

配置 `/etc/feishu-ai-coach/alerts.env`；CRM 对应 `/etc/juan-beauty-crm/live.env` 的 `BEAUTY_ALERT_RELAY_SECRET`。这些文件只允许 root 读取。原机器人不需要该密钥。

```sh
sudo systemctl status feishu-alerts --no-pager
sudo journalctl -u feishu-alerts --since '30 minutes ago' --no-pager
curl http://127.0.0.1:3235/health
```

日志只记录通知编号、成功标识和脱敏错误码，不写 token、群正文或原始响应。数据状态位于 CRM MySQL 新增表 `beauty_monitor_notifications`，已发送/最终失败记录保留90天。

## 投递与安全

CRM 规则评估与通知入队同事务提交；机器人15秒轮询领取租约。服务重启不会丢失已入队通知。相同通知使用同一个飞书 uuid；失败指数退避，最多10次且首次尝试起最多50分钟，之后失败待人工检查，不无限刷群。丢失 ACK 后可重新领取并重复提交相同 uuid；受飞书去重窗口约束，不能承诺跨所有故障的严格一次投递。

内部 pull/ack 只允许 loopback + 专用密钥；Nginx 对公网 `/api/beauty/v1/internal/monitor/` 返回404。测试接口有管理员鉴权、固定消息、固定群、请求ID幂等和每分钟3条限流，不接受任意收件人或任意通知正文。

飞书机器人必须已经加入该群，并开通应用发送消息权限；失败看 `FEISHU_<code>`，不要把 API 返回全文写入日志。参考[飞书发送消息接口](https://open.feishu.cn/document/server-docs/im-v1/message/create)。

边界：本服务与国内业务服务器同机，能通知运行中的指标异常，但整台主机断电或断网时不能及时自救告警；这需要后续独立的外部存活探测。当前没有把旧录音工作流迁移上云。
