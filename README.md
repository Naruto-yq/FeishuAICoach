# Feishu AI Coach

本地飞书机器人：接收飞书群里的录音/音频文件，下载资源，上传到飞书妙记生成逐字稿，并以 `.txt` 文件回复到原消息，同时 @ 发送录音的成员，最后把录音和逐字稿归档到 GitHub。

## 本地启动

1. 在 `.env` 里填写配置。
2. 启动机器人：

```bash
npm start
```

机器人启动后会建立飞书长连接。可以在飞书里给机器人发送 `测试` 或 `ping`，验证事件是否已经打通。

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

如果“接收群内全部消息”或“飞书妙记/云空间”相关权限进入管理员审批，需要审批通过并发布新版本后才会生效。

## 飞书妙记配置

当前默认使用飞书妙记：

```env
TRANSCRIBE_PROVIDER=feishu_minutes
FEISHU_OPEN_BASE_URL=https://open.feishu.cn
FEISHU_ACCOUNTS_BASE_URL=https://accounts.feishu.cn
FEISHU_MINUTES_REFRESH_TOKEN=
FEISHU_MINUTES_DRIVE_FOLDER_TOKEN=
FEISHU_MINUTES_DRIVE_PARENT_TYPE=explorer
FEISHU_MINUTES_POLL_INTERVAL_MS=15000
FEISHU_MINUTES_POLL_TIMEOUT_MS=7200000
FEISHU_MINUTES_UPLOAD_MAX_BYTES=6442450944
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
- 按当前模板生成 `.txt` 文件并回复群消息
- 把原始录音和逐字稿同步到 GitHub `raw_material`

`FEISHU_MINUTES_DRIVE_FOLDER_TOKEN` 为空时，录音会上传到授权用户的云空间根目录。如果想单独建一个“AI Coach 录音”文件夹，可以把这个文件夹 URL 里的 folder token 填进来。

飞书妙记官方上传链路支持 `.m4a` 等常见音视频格式，原始媒体最大 6GB、最长 6 小时。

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

机器人会尽量从飞书事件、消息详情和通讯录接口里读取发送人名称。如果飞书只返回 `ou_...` 这样的 open_id，可以在 `.env` 里加本地别名：

```env
FEISHU_SENDER_NAME_ALIASES=ou_xxx=余钦,ou_yyy=张三
```

也可以使用 JSON：

```env
FEISHU_SENDER_NAME_ALIASES={"ou_xxx":"余钦","ou_yyy":"张三"}
```

别名会优先用于下载音频和逐字稿文件名。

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
- 发送回群里的逐字稿备份保存在 `transcripts/`，文件名格式为 `<yyyy-MM-dd-HH-mm-ss>-<发送人>-<原录音名>-逐字稿.txt`
- 逐字稿文件内容会重排成类似 `Record/逐字稿/科技园路3.txt` 的格式：首行日期和总时长，随后是关键词和按说话人分段的文字记录

这两个目录已加入 `.gitignore`。

## GitHub 归档

机器人会把每条录音和对应逐字稿复制到 GitHub 工程目录，并自动提交、推送：

```env
RAW_MATERIAL_SYNC_ENABLED=true
RAW_MATERIAL_REPO_DIR=/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty/raw_material
RAW_MATERIAL_DAILY_DIR_SUFFIX=录音+逐字稿
RAW_MATERIAL_GIT_PULL_REBASE=true
RAW_MATERIAL_GIT_PUSH=true
RAW_MATERIAL_MAX_FILE_BYTES=100000000
```

每日目录格式为 `<yyyyMMdd>录音+逐字稿`，例如：

```text
raw_material/20260726录音+逐字稿/
```

提交时只提交本次复制进去的录音和逐字稿，不会顺手提交 `raw_material` 仓库里的其他改动。如果临时只想本地归档、不推送 GitHub，可以设置：

```env
RAW_MATERIAL_GIT_PUSH=false
```
