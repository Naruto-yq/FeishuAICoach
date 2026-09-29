# Feishu AI Coach

本地飞书机器人：接收飞书群里的录音/音频文件，下载资源，上传到飞书妙记生成逐字稿；也可以直接接收群里分享的飞书妙记录音卡片、妙记文字记录文档，读取已有逐字稿。随后自动识别录音类型，调用 Codex 生成美容师服务分析或当日复盘总结 HTML，截图回复到原消息并 @ 发送录音/妙记/文字记录的成员，最后把逐字稿和分析报告归档到 GitHub。群里发送每日预约表图片时，机器人也会识别预约客户并生成客情提醒截图，分别 @ 对应美容师。

## 本地启动

1. 在 `.env` 里填写配置。
2. 启动机器人：

```bash
npm start
```

机器人启动后会建立飞书长连接。可以在飞书里给机器人发送 `测试` 或 `ping`，验证事件是否已经打通。

群里直接发送录音/音频文件、飞书妙记录音卡片、妙记文字记录文档、预约表图片时，机器人会自动处理，不需要 @ AI Coach。`@AI Coach` 只用于手动指令和小棉袄生成。

如果希望 terminal 实时显示日志，同时继续写入 `logs/feishu-ai-coach.log`，使用：

```bash
npm run start:console
```

机器人如果已经在后台 `screen` 会话里运行，可以用下面任一方式看实时进度：

```bash
npm run logs:tail
npm run console:attach
```

`logs:tail` 只是查看日志，按 `Ctrl+C` 不会停止机器人。`console:attach` 会接入机器人控制台；想退出查看但不停止机器人，按 `Ctrl+A`，再按 `D`。

## 手动补处理

如果某条录音或飞书妙记当时没有自动处理，管理员可以在飞书群里引用/回复那条消息，并发送 `处理`、`补处理`、`重新处理`、`分析一下` 或 `转写`。机器人会读取被引用的原消息，按完整流程重新生成逐字稿和分析报告，并 @ 原发送人。

如果飞书妙记已经完成、只想重新生成总结分析，可以引用原录音发送 `重新分析` 或 `重新总结`。机器人会复用本地已保存的逐字稿，不重新下载录音，也不会再次上传飞书妙记。

机器人也有自动补漏扫描：长连接短暂断开或网络抖动时，如果某条录音事件没有实时到达，机器人会定时扫描已知群聊里新出现的录音/妙记/文字记录，并自动加入处理队列。

如果想手动指定录音类型，可以在指令里加一句：

```text
按服务录音处理
按晚总结处理
```

同样适用于批量处理，例如 `批量处理妃妃 7月25日录音，按晚总结处理`，或 `开始处理清单，按服务录音处理`。

## 飞书应用配置

已提供配置脚本：

```bash
npm run configure:feishu
```

脚本会打开飞书确认页，为当前应用添加：

- 接收消息事件：`im.message.receive_v1`
- 消息收发权限
- 消息资源下载权限
- 接收群里 @ 机器人消息的权限
- 接收群内全部消息的权限
- 读取用户基础信息的权限，用于让下载音频和逐字稿文件名包含发送人名称
- 上传文件到云空间的权限
- 生成飞书妙记、读取飞书妙记基础信息和逐字稿产物的权限
- 读取新版飞书文档纯文本内容的权限 `docx:document:readonly`，用于处理群里直接分享的妙记文字记录文档

如果“接收群内全部消息”“飞书妙记/云空间”或“飞书文档读取”相关权限进入管理员审批，需要审批通过并发布新版本后才会生效。

## 飞书妙记配置

当前默认使用飞书妙记：

```env
TRANSCRIBE_PROVIDER=feishu_minutes
FEISHU_OPEN_BASE_URL=https://open.feishu.cn
FEISHU_ACCOUNTS_BASE_URL=https://accounts.feishu.cn
FEISHU_MINUTES_REFRESH_TOKEN=
FEISHU_MINUTES_DRIVE_FOLDER_TOKEN=
FEISHU_MINUTES_DRIVE_PARENT_TYPE=explorer
FEISHU_MINUTES_POLL_INTERVAL_MS=5000
FEISHU_MINUTES_POLL_TIMEOUT_MS=7200000
FEISHU_MINUTES_UPLOAD_MAX_BYTES=6442450944
FEISHU_MINUTES_WEB_UPLOAD_ENABLED=true
FEISHU_MINUTES_WEB_COOKIE=
FEISHU_MINUTES_WEB_BASE_URL=https://meetings.feishu.cn
FEISHU_MINUTES_SPACE_BASE_URL=https://internal-api-space.feishu.cn
FEISHU_MINUTES_WEB_UPLOAD_BLOCK_BYTES=4194304
FEISHU_MINUTES_WEB_UPLOAD_LANGUAGE=mixed
```

飞书妙记上传接口需要用户身份授权。首次使用先运行：

```bash
npm run configure:feishu
npm run auth:feishu-minutes
```

`npm run auth:feishu-minutes` 会给出一个飞书授权链接。用飞书打开并确认后，脚本会把 `FEISHU_MINUTES_REFRESH_TOKEN` 写入 `.env`。之后机器人会自动用 refresh token 换取 user access token。

飞书妙记主流程：

- 机器人先从飞书群下载录音到本地 `downloads/`
- 使用授权用户身份上传录音到飞书云空间
- 调用飞书妙记上传接口生成妙记
- 轮询飞书妙记产物，拿到逐字稿
- 如果群里直接发送飞书妙记录音卡片或妙记链接，机器人会跳过音频下载/上传，直接读取该妙记的逐字稿
- 如果群里直接发送妙记导出的“文字记录”飞书文档，机器人会读取文档纯文本，保存为本地逐字稿，然后直接进入 AI 分析和 GitHub 归档
- 按当前模板生成 `.txt` 文件，只同步到 GitHub `raw_material`，不再回发群消息
- 自动识别录音类型，并使用 Codex 生成美容师服务分析 HTML 或当日复盘总结 HTML，截图后回复飞书群
- 把 HTML 和截图同步到 GitHub `experiments`

`FEISHU_MINUTES_DRIVE_FOLDER_TOKEN` 为空时，录音会上传到授权用户的云空间根目录。如果想单独建一个“AI Coach 录音”文件夹，可以把这个文件夹 URL 里的 folder token 填进来。

飞书妙记官方上传链路支持 `.m4a` 等常见音视频格式，原始媒体最大 6GB、最长 6 小时。

飞书开放平台 `minutes/upload` 只能从云空间 `file_token` 导入妙记；大文件如果被 Drive OpenAPI 限制，机器人会改走飞书妙记网页端同款的本地文件上传链路，原始录音不压缩、不重编码。该链路需要配置 `FEISHU_MINUTES_WEB_COOKIE`，cookie 内必须包含 `bv_csrf_token`。

如果 Chrome 已经登录飞书妙记，可以自动从 Chrome Cookie 库刷新 `FEISHU_MINUTES_WEB_COOKIE`：

```bash
npm run refresh:feishu-cookie
```

`npm start` 也会在启动机器人前自动尝试刷新一次。若 Chrome 登录态已过期，需要先在 Chrome 重新登录飞书妙记。

## 录音分析配置

服务资料生成后，机器人会先识别类型：客户服务使用 `prompts/美容师服务分析_prompt.md`，晚总结使用 `prompts/当日复盘总结_prompt.md`。默认调用本机 Codex CLI 生成 HTML 报告，再用 Chrome 截图后回复飞书群。报告回复后，美容师档案继续按既有流程更新；已识别客户则会直接使用 `prompts/从服务录音提取客户画像prompt_v3.md`，结合其已有档案和本次服务资料生成 v3 客户画像、HTML 页面并发布到客户画像网页。WorkBuddy 仍保留为可回退方案。

```env
BL71_REPO_DIR=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty
AI_ANALYSIS_ENABLED=true
SERVICE_ANALYSIS_PROVIDER=codex
SERVICE_ANALYSIS_PROMPT_PATH=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/prompts/美容师服务分析_prompt.md
SERVICE_ANALYSIS_EXPERIMENTS_DIR=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/experiments
SERVICE_ANALYSIS_DAILY_DIR_SUFFIX=美容师服务分析
SERVICE_ANALYSIS_REPORT_FILE_SUFFIX=美容师服务分析报告
DAILY_REVIEW_PROMPT_PATH=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/prompts/当日复盘总结_prompt.md
DAILY_REVIEW_DAILY_DIR_SUFFIX=当日复盘总结
DAILY_REVIEW_REPORT_FILE_SUFFIX=当日复盘总结报告
RECORDING_TYPE_DETECTION_ENABLED=true
RECORDING_TYPE_PROMPT_PATH=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/prompts/录音类型识别_prompt.md
RECORDING_TYPE_TIMEOUT_MS=180000
RECORDING_TYPE_MAX_TRANSCRIPT_CHARS=24000
RECORDING_TYPE_RULE_CONFIDENCE_THRESHOLD=0.88
RECORDING_TYPE_AI_CONFIDENCE_THRESHOLD=0.75
PROFILE_UPDATE_ENABLED=true
PROFILE_UPDATE_PROMPT_PATH=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/prompts/美容师画像和客户画像更新_prompt.md
PROFILE_UPDATE_TIMEOUT_MS=900000
PROFILE_UPDATE_MAX_CONTEXT_CHARS=120000
CUSTOMER_PROFILE_V3_ENABLED=true
CUSTOMER_PROFILE_V3_PIPELINE_PATH=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/scripts/customer-profile-v3-pipeline.mjs
CUSTOMER_PROFILE_V3_DEPLOY_ENABLED=true
CUSTOMER_PROFILE_V3_TIMEOUT_MS=1800000
XIAOMIAN_AO_ENABLED=true
XIAOMIAN_AO_PROMPT_PATH=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/prompts/小棉袄_标准_prompt.md
XIAOMIAN_AO_OUTPUTS_DIR=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/outputs/a_小棉袄
XIAOMIAN_AO_TIMEOUT_MS=600000
XIAOMIAN_AO_MAX_CONTEXT_CHARS=100000
XIAOMIAN_AO_SEARCH_FILE_LIMIT=20
APPOINTMENT_REMINDER_ENABLED=true
APPOINTMENT_REMINDER_PROMPT_PATH=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/prompts/客情提醒_prompt.md
APPOINTMENT_REMINDER_DAILY_DIR_SUFFIX=客情提醒
APPOINTMENT_REMINDER_TIMEOUT_MS=600000
APPOINTMENT_REMINDER_MAX_CONTEXT_CHARS=60000
APPOINTMENT_REMINDER_SEARCH_FILE_LIMIT=6
APPOINTMENT_REMINDER_IMAGE_OCR_REASONING_EFFORT=medium
APPOINTMENT_REMINDER_HTML_REASONING_EFFORT=high
APPOINTMENT_REMINDER_TEST_CHAT_IDS=
FEISHU_AI_COACH_LOG_FILE=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/FeishuAICoach/logs/feishu-ai-coach.log
CODEX_CLI_PATH=/opt/homebrew/bin/codex
CODEX_MODEL=gpt-5.5
CODEX_REASONING_EFFORT=xhigh
CODEX_SERVICE_TIER=priority
CODEX_TIMEOUT_MS=1800000
WORKBUDDY_NODE_PATH=/Users/qin.yu/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/bin/node
WORKBUDDY_CLI_PATH=/Applications/WorkBuddy.app/Contents/Resources/app.asar.unpacked/cli/bin/codebuddy
WORKBUDDY_MODEL=kimi-k3
WORKBUDDY_MAX_TURNS=1
WORKBUDDY_TIMEOUT_MS=1800000
ANALYSIS_SCREENSHOT_CHROME_PATH=/Applications/Google Chrome.app/Contents/MacOS/Google Chrome
ANALYSIS_SCREENSHOT_WIDTH=1280
ANALYSIS_SCREENSHOT_QUALITY=82
ANALYSIS_SCREENSHOT_MAX_BYTES=10000000
EXPERIMENTS_GIT_PULL_REBASE=true
EXPERIMENTS_GIT_PUSH=true
```

分析报告每日目录会按类型区分：

```text
experiments/20260726美容师服务分析/
experiments/20260726当日复盘总结/
```

飞书图片上传限制为 10MB，机器人会优先用较高宽度和质量截图；如果截图超过限制，会自动降低宽度和 JPEG 质量。

当前 Codex 默认使用 `gpt-5.5`，推理强度 `xhigh`，也就是 ChatGPT 5.5 极高。注意“极高”会更认真，但不一定总是最快；如果想进一步压缩耗时，可以把 `CODEX_REASONING_EFFORT` 改成 `high` 或 `medium` 做对照。

如果要临时切回 WorkBuddy，可以配置 `SERVICE_ANALYSIS_PROVIDER=workbuddy`，再通过 `WORKBUDDY_MODEL` 指定模型。当前已验证 Kimi-K3 对应的 CLI 模型 ID 是 `kimi-k3`。

## 预约表客情提醒

群里发送每日预约表照片时，机器人会尝试识别表头美容师、预约客户和到店时间，并根据 `prompts/客情提醒_prompt.md` 生成简短 HTML 截图发回群里。

当前美容师简称会自动归一：

- `琴`、常见 OCR 误读 `零` => `淑琴`
- `可` => `可可`
- `妃`、常见 OCR 误读 `菲`、`姣` => `妃妃`
- `靓`、`靓靓`、`靚靚` => `陈靓靓`

机器人会按美容师分别生成客情提醒图，并尽量从 `.env` 的 `FEISHU_SENDER_NAME_ALIASES` 或本地日志里反查飞书 `open_id` 来 @ 对应美容师。识别不确定的表头会在图中标注“待确认”，不会硬猜美容师。生成的 HTML 和截图会归档到：

```text
experiments/20260805客情提醒/
```

如果预约客户已有 `knowledge_base/客户画像/`，提醒会结合客户画像和相关历史材料给出服务注意点和推荐话术。如果没有客户画像，机器人不会编造客情，只提醒到店时间，并建议美容师做好现场状态确认、服务反馈和后续客情补充。

如果要先在测试群验证，可以把测试群的 `chat_id` 填到：

```env
APPOINTMENT_REMINDER_TEST_CHAT_IDS=oc_xxx
```

测试群命中后，机器人仍会按美容师分别生成提醒图，但每张都会统一 @ 发预约表图片的人，不会打扰真实美容师。多个测试群用英文逗号分隔。

## 小棉袄按客户生成

群里可以直接 @ AI Coach，让它按客户名输出简短小棉袄：

```text
@AI Coach 帮我写一份徐姐的小棉袄
@AI Coach 给黄姐写小棉袄
@AI Coach 帮我写一份徐姐的小棉袄，她最近睡眠不好，孩子考试压力也大，想让她感觉被惦记一下
```

小棉袄必须 @ AI Coach 才会触发；普通聊天里只出现“小棉袄”关键词不会触发生成。请求里如果顺手写了客户最近发生的事、情绪状态、身体需求或希望关心的点，机器人会把这段补充作为最高优先级参考；即使 GitHub 知识库里暂时没有该客户画像，也可以基于这段补充先生成。

机器人会综合：

- `knowledge_base/客户画像/` 里的客户画像
- `raw_material/` 里的相关录音文字稿
- `experiments/` 里的相关美容师服务分析报告
- `knowledge_base/美容师画像/` 里与触发人名称匹配的美容师画像

生成结果会直接回复飞书群，并归档到 `outputs/a_小棉袄/<yyyyMMdd>小棉袄/`，随后后台提交、推送到 GitHub。若没有找到该客户的画像或相关材料，且请求里也没有足够客户近况，机器人会提示补充一段客户情况后再生成。

## 豆包语音妙记配置（可选兜底）

如果需要切回豆包语音妙记：

```env
TRANSCRIBE_PROVIDER=volc_lark_minutes
VOLCENGINE_LARK_MINUTES_API_KEY=your_volcengine_api_key
VOLCENGINE_LARK_MINUTES_FILE_SOURCE=tos
VOLCENGINE_LARK_MINUTES_KEEP_ORIGINAL_MEDIA=true
VOLCENGINE_LARK_MINUTES_SOURCE_LANG=zh_cn
VOLCENGINE_LARK_MINUTES_SPEAKER_IDENTIFICATION=true
VOLCENGINE_LARK_MINUTES_NUMBER_OF_SPEAKER=0
VOLCENGINE_LARK_MINUTES_SPEAKER_COUNT_RULES=
VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_FALLBACK=false
VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_MAX_SPEAKERS=6
VOLCENGINE_LARK_MINUTES_ENABLE_SUMMARY=true
VOLCENGINE_TOS_ACCESS_KEY_ID=your_tos_access_key_id
VOLCENGINE_TOS_SECRET_ACCESS_KEY=your_tos_secret_access_key
VOLCENGINE_TOS_REGION=cn-beijing
VOLCENGINE_TOS_ENDPOINT=tos-cn-beijing.volces.com
VOLCENGINE_TOS_BUCKET=your-private-bucket
VOLCENGINE_TOS_PREFIX=feishu-ai-coach/audio
VOLCENGINE_TOS_PRESIGNED_EXPIRES_SECONDS=21600
VOLCENGINE_TOS_DELETE_AFTER_TRANSCRIBE=true
```

新版火山控制台通常只需要 `VOLCENGINE_LARK_MINUTES_API_KEY`。旧版控制台才需要：

```env
VOLCENGINE_LARK_MINUTES_APP_KEY=your_volcengine_app_key
VOLCENGINE_LARK_MINUTES_ACCESS_KEY=your_volcengine_access_key
```

豆包语音妙记的提交接口需要一个公网可访问的音频 URL。正式长期使用时，推荐使用 TOS 私有桶：

- 机器人先从飞书下载录音到本地 `downloads/`
- `VOLCENGINE_LARK_MINUTES_KEEP_ORIGINAL_MEDIA=true` 时，直接上传飞书下载下来的原始文件，例如 `.m4a`
- 如果把 `VOLCENGINE_LARK_MINUTES_KEEP_ORIGINAL_MEDIA` 改成 `false`，格式不是豆包语音妙记直接支持的音频/视频时，会先自动转 MP3
- 上传到 TOS 私有桶的 `VOLCENGINE_TOS_PREFIX`
- 生成一个临时 GET 预签名 URL，默认有效期 6 小时
- 把这个 URL 提交给豆包语音妙记
- 任务完成后默认删除 TOS 临时音频

`VOLCENGINE_TOS_ACCESS_KEY_ID` 和 `VOLCENGINE_TOS_SECRET_ACCESS_KEY` 是火山引擎访问控制里的 Access Key，不是豆包语音妙记的 API Key。这个 AK/SK 需要至少有当前 Bucket 的 `PutObject`、`GetObject`、`DeleteObject` 权限。

`VOLCENGINE_LARK_MINUTES_NUMBER_OF_SPEAKER` 用来指定默认说话人数量。当前默认 `0`，表示让算法自动识别。如果后续发现普通美容师和顾客对话仍然只返回一个说话人，可以再改成 `2` 做对照测试。

`VOLCENGINE_LARK_MINUTES_SPEAKER_COUNT_RULES` 用来按文件名关键词覆盖默认人数，格式是 `关键词:人数`，按从左到右的顺序匹配。当前为空，避免覆盖默认的自动识别。以后如果要恢复规则，可以配置类似 `晚总结:0,会议:0,到店:2,顾客:2`。

`VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_FALLBACK` 是本地声纹聚类兜底：当豆包语音妙记只返回一个说话人时，机器人会在本机跑一次声纹聚类，只把说话人标签合并回豆包文本，不会再次调用豆包。这个兜底比较耗时，默认关闭；只有在能接受等待时间、但必须尽量拆分说话人时再打开。

如果临时测试仍想用本机公网隧道，可以把 `VOLCENGINE_LARK_MINUTES_FILE_SOURCE` 改成 `public_base_url`，再配置：

```env
VOLCENGINE_LARK_MINUTES_PUBLIC_BASE_URL=https://your-public-tunnel.example.com
VOLCENGINE_LARK_MINUTES_FILE_SERVER_PORT=8787
```

这种模式下机器人会在本机启动临时文件服务并通过公网隧道暴露音频。正式使用优先选 TOS。

## 本地转写配置（可选）

如果需要切回本地模型：

```env
TRANSCRIBE_PROVIDER=local
LOCAL_TRANSCRIBER_ROOT=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty
LOCAL_TRANSCRIBER_MODEL_SIZE=small
LOCAL_TRANSCRIBER_DEVICE=cpu
LOCAL_TRANSCRIBER_COMPUTE_TYPE=int8
TRANSCRIPT_LANGUAGE=zh
```

本地脚本依赖 `ffmpeg`、`ffprobe` 和 `LOCAL_TRANSCRIBER_ROOT/.venv-local-transcriber`。如果本地环境还没准备好，先到 `LOCAL_TRANSCRIBER_ROOT` 运行：

```bash
./setup_local_transcriber.sh
```

## 发送人名称

机器人会尽量从飞书事件、消息详情、群成员名片和通讯录接口里读取发送人名称。如果飞书只返回 `用户900016` 或 `ou_...` 这样的占位名，可以在 `.env` 里加本地别名：

```env
FEISHU_SENDER_NAME_ALIASES=ou_xxx=余钦,ou_yyy=张三
```

也可以使用 JSON：

```env
FEISHU_SENDER_NAME_ALIASES={"ou_xxx":"余钦","ou_yyy":"张三"}
```

别名会优先用于下载音频和逐字稿文件名。除了 `ou_...` 这类用户 ID，也可以把飞书返回的占位名作为兜底键：

```env
FEISHU_SENDER_NAME_ALIASES=用户900016=陈靓靓,用户317927=淑琴,用户682517=均
```

如果希望机器人自动从群成员名片里读取真实姓名，需要给自建应用开通 `im:chat.members:read` 权限，并发布新版本。可以运行 `npm run configure:feishu` 重新打开权限配置页。

## 录音处理队列

机器人收到录音、飞书妙记，或收到“引用录音并 @AI Coach 处理”的指令后，会先回复收到，再把耗时的转写和分析任务放入队列。默认一次处理 1 条，适合长录音，避免本机同时跑太多任务：

```env
PROCESSING_CONCURRENCY=1
PROCESSING_RECENT_AUDIO_FALLBACK=true
PROCESSING_DEDUP_COMPLETED_WINDOW_MS=21600000
PROCESSING_COMPLETED_HISTORY_ENABLED=true
PROCESSING_COMPLETED_HISTORY_MAX_ITEMS=5000
PROCESSING_TASK_TIMEOUT_MS=2700000
PROCESSING_AUTO_CATCHUP_ENABLED=true
PROCESSING_AUTO_CATCHUP_INTERVAL_MS=60000
PROCESSING_AUTO_CATCHUP_MAX_PER_CHAT=20
PROCESSING_AUTO_CATCHUP_STARTUP_LOOKBACK_MS=0
BATCH_SELECTION_MAX_ITEMS=20
BATCH_SELECTION_EXPIRES_MS=86400000
```

如果希望并行处理，可以把它调成 `2` 或更高后重启机器人；并发越高，对电脑、飞书妙记上传和 Codex 分析的压力也越大。

`PROCESSING_TASK_TIMEOUT_MS` 是单条录音的总处理时限，默认 `2700000` 毫秒，也就是 45 分钟。无论卡在下载、上传、妙记轮询、报告分析、截图还是发送结果，只要超过这个时限，机器人会跳过当前录音并继续队列里的下一条；如果要完整重跑，引用原录音发送“重新处理”；如果妙记已有结果，只需发送“重新分析”。

队列会写入本地 `data/processing-queue.json`，机器人重启后会恢复未完成任务。已完成的消息会写入 `data/processed-messages.json`，并且启动时会从 `transcripts/om_...` 里的已生成报告反推补录，所以同一条录音已经处理完成后不会因为重启或自动补漏扫描再次入队；如果确实要完整重跑，引用原消息发送“重新处理”或“重跑”，只重跑总结则发送“重新分析”或“重新总结”。

如果录音文件名采用 `美容师名_客户名-日期`、`美容师名_客户名-其他描述-日期`，或 `美容师名-客户名-日期` 形式，例如 `妃妃_徐姐-20260730.m4a`、`靓靓-李晶-26.7.30.m4a`，机器人会优先从文件名识别美容师和客户名。识别成功后，服务客户录音的逐字稿、分析报告和截图都会统一命名为 `yyyy-MM-dd-HH-mm-ss-美容师名-客户名-原录音标识-产物类型`；小棉袄归档也会包含美容师名和客户名。识别不出来时使用 `美容师未识别` 或 `客户未识别` 占位，不再只使用 `用户900016` 或 `新录音`。

报告 HTML 的 `<title>` 和页面主标题会统一为类似：

```text
美容师服务分析报告｜美容师：妃妃｜客户：徐姐｜日期：2026年7月30日
```

`PROCESSING_RECENT_AUDIO_FALLBACK=true` 只用于没有明确引用 ID 的手动处理消息；如果已经引用到某条消息，但那条消息不是录音/飞书妙记/文字记录，机器人会直接提示“引用的不是可处理消息”，不会再自动猜最近一条录音，避免批量处理时误处理同一条录音。

也可以在群里发批量命令，让机器人从当前群历史里向前查找录音/音频文件/飞书妙记/文字记录并批量入队：

```text
@AI Coach 批量处理最近5条录音
@AI Coach 处理最近10条录音
@AI Coach 批量处理这个人最近5条录音
@AI Coach 重新处理最近3条录音
```

不写数量时默认处理最近 5 条，单次最多 20 条。带“这个人 / 同一个人 / 同发送人”时，会以最近一条录音的发送人为准，只处理这个人的录音。批量命令只回复一条汇总消息；每条录音处理完成后，报告仍然会回复到原录音下面并 @ 原发送人。

也可以按“某个人 + 某一天”批量触发，机器人会查当前群里该用户在该日期发送的可处理录音/妙记/文字记录：

```text
@AI Coach 批量处理妃妃 7月25日录音
@AI Coach 处理可可 2026-07-25 的录音
@AI Coach 重新处理淑琴 20260725 文字记录
```

日期支持 `7月25日`、`2026-07-25`、`20260725`、`今天`、`昨天`、`前天`。发送人会优先匹配飞书真实姓名，再使用 `.env` 里的 `FEISHU_SENDER_NAME_ALIASES` 兜底。

如果想指定某几条录音，而不是让机器人自动找最近几条，可以使用“批量清单”：

```text
1. 引用第 1 条录音，发送：@AI Coach 加入批量
2. 引用第 2 条录音，发送：@AI Coach 加入批量
3. 引用第 3 条录音，发送：@AI Coach 加入批量
4. 选完后发送：@AI Coach 开始处理清单
```

辅助命令：

```text
@AI Coach 查看批量清单
@AI Coach 移出批量
@AI Coach 清空批量清单
@AI Coach 重新处理清单
```

批量清单按“群 + 操作者”隔离，默认最多 20 条，24 小时后过期。也支持在一条消息里写多个飞书消息 ID，例如 `@AI Coach 处理 om_xxx om_yyy`，机器人会把这些指定消息加入队列。

## OpenAI 配置（可选）

在 `.env` 填写：

```env
TRANSCRIBE_PROVIDER=openai
OPENAI_API_KEY=sk-...
OPENAI_TRANSCRIBE_MODEL=gpt-4o-transcribe
TRANSCRIPT_LANGUAGE=zh
```

切到 OpenAI 后，填好 `OPENAI_API_KEY` 并重启 `npm start` 即可生效。

## 输出文件

- 下载的音频保存在 `downloads/`，文件名格式为 `<yyyy-MM-dd-HH-mm-ss>-<发送人>-<原录音名>`
- 转写完整输出保存在 `transcripts/<message_id>/`
- 逐字稿备份保存在 `transcripts/`，文件名格式为 `<yyyy-MM-dd-HH-mm-ss>-<发送人>-<原录音名>-逐字稿.txt`
- 逐字稿文件内容会重排成类似 `Record/逐字稿/科技园路3.txt` 的格式：首行日期和总时长，随后是关键词和按说话人分段的文字记录
- Codex/WorkBuddy 原始输入/输出、HTML 和截图备份保存在 `transcripts/<message_id>/service_analysis/`

这些本地工作目录已加入 `.gitignore`。逐字稿不再作为飞书文件回复，飞书群只收到服务分析截图。

## GitHub 归档

机器人会把每条录音对应的逐字稿复制到 GitHub 工程目录，并自动提交、推送。录音源文件默认只保存在本机 `downloads/`，暂不上传 GitHub：

```env
RAW_MATERIAL_SYNC_ENABLED=true
RAW_MATERIAL_UPLOAD_AUDIO=false
RAW_MATERIAL_REPO_DIR=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/raw_material
RAW_MATERIAL_DAILY_DIR_SUFFIX=录音+逐字稿
RAW_MATERIAL_GIT_PULL_REBASE=true
RAW_MATERIAL_GIT_PUSH=true
RAW_MATERIAL_MAX_FILE_BYTES=104857600
GIT_COMMAND_TIMEOUT_MS=300000
```

每日目录格式为 `<yyyyMMdd>录音+逐字稿`，例如：

```text
raw_material/20260726录音+逐字稿/
```

提交时只提交本次复制进去的逐字稿、HTML 报告和截图，不会顺手提交仓库里的其他改动。如果后续要恢复上传录音源文件，可以设置 `RAW_MATERIAL_UPLOAD_AUDIO=true`。

为了减少飞书群等待时间，机器人会先回复分析完成消息和截图，再把逐字稿、HTML 报告和截图排队后台推送到 GitHub。如果临时只想本地归档、不推送 GitHub，可以设置：

```env
RAW_MATERIAL_GIT_PUSH=false
```

美容师服务分析 HTML 和截图会复制到 `experiments/<yyyyMMdd>美容师服务分析/`，并单独提交、推送。临时只想本地归档时可以设置：

```env
EXPERIMENTS_GIT_PUSH=false
```

GitHub 后台归档中的单个 `git` 命令默认 5 分钟超时，由 `GIT_COMMAND_TIMEOUT_MS=300000` 控制，避免网络卡住时长期阻塞后续归档。

## 云端监控告警

新增独立告警入口 `src/alert-server.js`，复用飞书应用发送告警及恢复通知，保留原录音机器人的代码与本机运行方式。测试网站、部署脚本、安全边界与运维说明见 [告警部署说明](docs/alerts-deployment.md)。
