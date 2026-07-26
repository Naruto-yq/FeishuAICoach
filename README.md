# Feishu AI Coach

本地飞书机器人：接收飞书群里的录音/音频文件，下载资源，调用本地转写模型生成逐字稿，并以 `.txt` 文件回复到原消息，同时 @ 发送录音的成员。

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

如果“接收群内全部消息”进入管理员审批，需要审批通过并发布新版本后才会生效。

## 本地转写配置

当前默认不调用 OpenAI API，而是调用上级目录里的本地转写脚本：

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
- 本地转写完整输出保存在 `transcripts/<message_id>/`
- 发送回群里的逐字稿备份保存在 `transcripts/`，文件名格式为 `<yyyy-MM-dd-HH-mm-ss>-<发送人>-<原录音名>-逐字稿.txt`
- 逐字稿文件内容会重排成类似 `Record/逐字稿/科技园路3.txt` 的格式：首行日期和总时长，随后是关键词和按说话人分段的文字记录

这两个目录已加入 `.gitignore`。
