import * as Lark from '@larksuiteoapi/node-sdk';
import dotenv from 'dotenv';
import OpenAI from 'openai';
import { spawn } from 'node:child_process';
import { createReadStream } from 'node:fs';
import { mkdir, readFile, stat, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, '..');
dotenv.config({ path: path.join(rootDir, '.env') });

const downloadsDir = path.join(rootDir, 'downloads');
const transcriptsDir = path.join(rootDir, 'transcripts');
const MAX_FEISHU_UPLOAD_BYTES = 30 * 1024 * 1024;

const {
  FEISHU_APP_ID,
  FEISHU_APP_SECRET,
  OPENAI_API_KEY,
  OPENAI_TRANSCRIBE_MODEL = 'gpt-4o-transcribe',
  TRANSCRIBE_PROVIDER = 'local',
  TRANSCRIPT_LANGUAGE = 'zh',
  LOCAL_TRANSCRIBER_ROOT = path.resolve(rootDir, '..'),
  LOCAL_TRANSCRIBER_MODEL_SIZE = 'small',
  LOCAL_TRANSCRIBER_DEVICE = 'cpu',
  LOCAL_TRANSCRIBER_COMPUTE_TYPE = 'int8',
  FEISHU_SENDER_NAME_ALIASES = '',
} = process.env;

const OPENAI_UPLOAD_LIMIT_BYTES = 25 * 1024 * 1024;
const TRANSCRIBE_PROMPT =
  '请转写为简体中文逐字稿，尽量保留口语表达、停顿语气和自然标点。';
const LOCAL_MEDIA_EXTENSIONS = new Set([
  '.aac',
  '.flac',
  '.m4a',
  '.mp3',
  '.mp4',
  '.ogg',
  '.opus',
  '.wav',
  '.webm',
  '.wma',
]);

if (!FEISHU_APP_ID || !FEISHU_APP_SECRET) {
  console.error('缺少飞书应用配置，请检查 .env 里的 FEISHU_APP_ID 和 FEISHU_APP_SECRET。');
  process.exit(1);
}

const baseConfig = {
  appId: FEISHU_APP_ID,
  appSecret: FEISHU_APP_SECRET,
  appType: Lark.AppType.SelfBuild,
  domain: Lark.Domain.Feishu,
};

const client = new Lark.Client(baseConfig);
const wsClient = new Lark.WSClient({
  ...baseConfig,
  loggerLevel: Lark.LoggerLevel.info,
});

const openai = OPENAI_API_KEY ? new OpenAI({ apiKey: OPENAI_API_KEY }) : null;
const seenMessageIds = new Set();
const senderNameCache = new Map();
const senderNameAliases = parseSenderNameAliases(FEISHU_SENDER_NAME_ALIASES);

function parseJson(raw, fallback = {}) {
  if (!raw) return fallback;
  try {
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

function parseSenderNameAliases(raw) {
  const aliases = new Map();
  const text = String(raw || '').trim();
  if (!text) return aliases;

  const jsonAliases = parseJson(text, null);
  if (jsonAliases && typeof jsonAliases === 'object' && !Array.isArray(jsonAliases)) {
    for (const [id, name] of Object.entries(jsonAliases)) {
      if (id && name) aliases.set(id.trim(), String(name).trim());
    }
    return aliases;
  }

  for (const item of text.split(/[,\n;]/)) {
    const trimmed = item.trim();
    if (!trimmed) continue;
    const separator = trimmed.includes('=') ? '=' : ':';
    const index = trimmed.indexOf(separator);
    if (index <= 0) continue;
    const id = trimmed.slice(0, index).trim();
    const name = trimmed.slice(index + 1).trim();
    if (id && name) aliases.set(id, name);
  }

  return aliases;
}

function sanitizeFileName(name) {
  return String(name || 'audio.ogg')
    .replace(/[\\/:"*?<>|]+/g, '_')
    .replace(/\s+/g, '_')
    .slice(0, 120);
}

function safeNamePart(name, fallback = '用户') {
  return sanitizeFileName(name || fallback).replace(/^\.+$/, fallback) || fallback;
}

function hasSupportedAudioExtension(fileName) {
  const ext = path.extname(fileName).toLowerCase();
  return LOCAL_MEDIA_EXTENSIONS.has(ext);
}

function buildDownloadName(messageId, messageType, content) {
  const rawName = content.file_name || content.name;
  if (rawName && hasSupportedAudioExtension(rawName)) {
    return sanitizeFileName(rawName);
  }

  if (rawName && path.extname(rawName).toLowerCase() === '.opus') {
    return sanitizeFileName(rawName.replace(/\.opus$/i, '.ogg'));
  }

  if (messageType === 'media') return `${messageId}.mp4`;
  return `${messageId}.ogg`;
}

function getMessage(data) {
  const event = data?.event || data;
  return event?.message || null;
}

function getSender(data) {
  const event = data?.event || data;
  const sender = event?.sender || {};
  const senderId = sender.sender_id || {};
  const eventName = sender.name || sender.sender_name || '';
  const fallbackName = senderId.open_id || senderId.user_id || senderId.union_id || '用户';

  return {
    id: senderId.open_id || senderId.user_id || senderId.union_id || '',
    idType: senderId.open_id ? 'open_id' : senderId.user_id ? 'user_id' : 'union_id',
    name: eventName || fallbackName,
    hasRealName: Boolean(eventName),
  };
}

async function getSenderNameFromMessage(messageId) {
  try {
    const resp = await client.im.v1.message.get({
      path: { message_id: messageId },
      params: {
        user_id_type: 'open_id',
        with_sender_name: true,
      },
    });
    const item = resp?.data?.items?.[0];
    return item?.sender?.sender_name || '';
  } catch (error) {
    console.warn(`无法通过消息详情读取发送人名称。`, error?.response?.data || error?.message || error);
    return '';
  }
}

async function resolveSenderName(sender, message = null) {
  if (!sender?.id) return sender;
  const cacheKey = `${sender.idType}:${sender.id}`;
  const aliasName = senderNameAliases.get(sender.id) || senderNameAliases.get(cacheKey);
  if (aliasName) {
    senderNameCache.set(cacheKey, aliasName);
    return { ...sender, name: aliasName, hasRealName: true };
  }

  if (senderNameCache.has(cacheKey)) {
    return { ...sender, name: senderNameCache.get(cacheKey) };
  }

  if (sender.hasRealName && sender.name && sender.name !== sender.id) {
    senderNameCache.set(cacheKey, sender.name);
    return sender;
  }

  if (message?.message_id) {
    const messageSenderName = await getSenderNameFromMessage(message.message_id);
    if (messageSenderName) {
      senderNameCache.set(cacheKey, messageSenderName);
      return { ...sender, name: messageSenderName, hasRealName: true };
    }
  }

  try {
    const resp = await client.contact.v3.user.get({
      path: { user_id: sender.id },
      params: { user_id_type: sender.idType },
    });
    const name = resp?.data?.user?.name || resp?.data?.user?.nickname;
    if (name) {
      senderNameCache.set(cacheKey, name);
      return { ...sender, name, hasRealName: true };
    }
  } catch (error) {
    console.warn(`无法读取发送人名称，使用 ${sender.id} 作为文件名兜底。`, error?.response?.data || error?.message || error);
  }

  senderNameCache.set(cacheKey, sender.name || sender.id);
  return sender;
}

function escapeAtText(text) {
  return String(text)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function atUser(sender) {
  if (!sender?.id) return '';
  return `<at user_id="${sender.id}">${escapeAtText(sender.name || '用户')}</at>`;
}

function stemOf(fileName, fallback = '录音') {
  const parsed = path.parse(fileName || '');
  return safeNamePart(parsed.name || fallback, fallback);
}

function getAttachment(message) {
  const messageType = message.message_type;
  const content = parseJson(message.content);
  const fileKey = content.file_key || content.fileKey;

  if (!fileKey) return null;

  if (messageType === 'audio') {
    return {
      fileKey,
      resourceType: 'file',
      fileName: buildDownloadName(message.message_id, messageType, content),
    };
  }

  if (messageType === 'media') {
    return {
      fileKey,
      resourceType: 'file',
      fileName: buildDownloadName(message.message_id, messageType, content),
    };
  }

  if (messageType === 'file') {
    const fileName = buildDownloadName(message.message_id, messageType, content);
    if (!hasSupportedAudioExtension(fileName)) return null;
    return {
      fileKey,
      resourceType: 'file',
      fileName,
    };
  }

  return null;
}

function splitMessage(text, maxLength = 3000) {
  const chunks = [];
  let rest = text;

  while (rest.length > maxLength) {
    let end = rest.lastIndexOf('\n', maxLength);
    if (end < maxLength * 0.6) end = maxLength;
    chunks.push(rest.slice(0, end));
    rest = rest.slice(end).trimStart();
  }

  if (rest) chunks.push(rest);
  return chunks;
}

async function replyText(messageId, text, sender = null) {
  const parts = splitMessage(text);
  const mention = atUser(sender);

  for (let index = 0; index < parts.length; index += 1) {
    const prefix = parts.length > 1 ? `逐字稿 ${index + 1}/${parts.length}\n\n` : '';
    const mentionPrefix = mention ? `${mention} ` : '';
    await client.im.v1.message.reply({
      path: { message_id: messageId },
      data: {
        msg_type: 'text',
        content: JSON.stringify({ text: `${mentionPrefix}${prefix}${parts[index]}` }),
      },
    });
  }
}

async function downloadMessageResource(message, attachment, sender) {
  await mkdir(downloadsDir, { recursive: true });
  const senderName = safeNamePart(sender?.name);
  const timestamp = formatFileTimestamp(messageDate(message));
  const fileName = `${timestamp}-${senderName}-${attachment.fileName}`;
  const filePath = path.join(downloadsDir, sanitizeFileName(fileName));

  const resp = await client.im.v1.messageResource.get({
    path: {
      message_id: message.message_id,
      file_key: attachment.fileKey,
    },
    params: {
      type: attachment.resourceType,
    },
  });

  await resp.writeFile(filePath);
  return filePath;
}

function runLocalTranscriber(inputFilePath, outputDir, workDir) {
  return new Promise((resolve, reject) => {
    const runner = path.join(LOCAL_TRANSCRIBER_ROOT, 'run_local_transcriber.sh');
    const args = [
      '--input-file',
      inputFilePath,
      '--output-dir',
      outputDir,
      '--work-dir',
      workDir,
      '--language',
      TRANSCRIPT_LANGUAGE || 'zh',
      '--model-size',
      LOCAL_TRANSCRIBER_MODEL_SIZE,
      '--device',
      LOCAL_TRANSCRIBER_DEVICE,
      '--compute-type',
      LOCAL_TRANSCRIBER_COMPUTE_TYPE,
      '--force',
    ];

    console.log(`启动本地转写：${runner} ${args.join(' ')}`);
    const child = spawn(runner, args, {
      cwd: LOCAL_TRANSCRIBER_ROOT,
      env: process.env,
    });

    let stderr = '';
    child.stdout.on('data', (data) => {
      process.stdout.write(`[local-transcriber] ${data}`);
    });
    child.stderr.on('data', (data) => {
      stderr += data.toString();
      process.stderr.write(`[local-transcriber] ${data}`);
    });
    child.on('error', reject);
    child.on('close', (code) => {
      if (code === 0) {
        resolve();
        return;
      }
      reject(new Error(`本地转写失败，退出码 ${code}。\n${stderr}`));
    });
  });
}

async function transcribeAudioLocal(filePath, messageId) {
  const outputDir = path.join(transcriptsDir, messageId);
  const workDir = path.join(rootDir, '.local_transcription_work', messageId);

  await mkdir(outputDir, { recursive: true });
  await mkdir(workDir, { recursive: true });
  await runLocalTranscriber(filePath, outputDir, workDir);

  const cleanTranscriptPath = path.join(outputDir, 'transcript_clean.txt');
  const rawTranscriptPath = path.join(outputDir, 'transcript.txt');
  const rawJsonPath = path.join(outputDir, 'transcript_raw.json');

  try {
    return {
      text: await readFile(cleanTranscriptPath, 'utf8'),
      outputDir,
      rawJsonPath,
    };
  } catch {
    return {
      text: await readFile(rawTranscriptPath, 'utf8'),
      outputDir,
      rawJsonPath,
    };
  }
}

async function transcribeAudioOpenAI(filePath) {
  if (!openai) {
    throw new Error('OPENAI_API_KEY_MISSING');
  }

  const transcript = await openai.audio.transcriptions.create({
    file: createReadStream(filePath),
    model: OPENAI_TRANSCRIBE_MODEL,
    language: TRANSCRIPT_LANGUAGE || undefined,
    prompt: TRANSCRIBE_PROMPT,
  });

  return {
    text: transcript.text || '',
    outputDir: null,
    rawJsonPath: null,
  };
}

async function transcribeAudio(filePath, messageId) {
  if (TRANSCRIBE_PROVIDER === 'openai') {
    return transcribeAudioOpenAI(filePath);
  }

  return transcribeAudioLocal(filePath, messageId);
}

function formatDuration(seconds) {
  seconds = Math.max(0, Math.round(Number(seconds) || 0));
  const h = Math.floor(seconds / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  const s = seconds % 60;
  const parts = [];
  if (h) parts.push(`${h}小时`);
  if (m) parts.push(`${m}分钟`);
  if (s || parts.length === 0) parts.push(`${s}秒`);
  return parts.join(' ');
}

function formatTranscriptTime(seconds) {
  seconds = Math.max(0, Math.round(Number(seconds) || 0));
  const h = Math.floor(seconds / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  const s = seconds % 60;
  if (h) {
    return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  }
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

function messageDate(message) {
  let createTime = Number(message?.create_time || message?.createTime || 0);
  if (createTime > 0) {
    if (createTime < 1_000_000_000_000) {
      createTime *= 1000;
    }
    return new Date(createTime);
  }
  return new Date();
}

function formatChineseDateTime(date = new Date()) {
  const parts = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: 'long',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
    hour12: true,
  }).formatToParts(date);
  const get = (type) => parts.find((part) => part.type === type)?.value || '';
  return `${get('year')}年${get('month')}${get('day')}日 ${get('dayPeriod')} ${get('hour')}:${get('minute')}`;
}

function formatFileTimestamp(date = new Date()) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(date);
  const get = (type) => parts.find((part) => part.type === type)?.value || '00';
  return `${get('year')}-${get('month')}-${get('day')}-${get('hour')}-${get('minute')}-${get('second')}`;
}

function normalizeSpeakerName(speaker) {
  const match = String(speaker || '').match(/说话人\s*(\d+)/);
  return match ? `说话人 ${match[1]}` : String(speaker || '说话人 1');
}

function extractKeywords(text, limit = 18) {
  const stopWords = new Set([
    '这个',
    '那个',
    '就是',
    '然后',
    '现在',
    '可以',
    '一下',
    '我们',
    '你们',
    '他们',
    '自己',
    '没有',
    '不是',
    '还是',
    '因为',
    '所以',
    '觉得',
    '的话',
    '是不是',
  ]);
  const counts = new Map();
  const matches = text.match(/[\u4e00-\u9fff]{2,6}/g) || [];

  for (const match of matches) {
    if (stopWords.has(match)) continue;
    if (/^(嗯|啊|哦|好|对|是|吧|哈)+$/.test(match)) continue;
    counts.set(match, (counts.get(match) || 0) + 1);
  }

  return [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].length - b[0].length)
    .slice(0, limit)
    .map(([keyword]) => keyword);
}

async function buildTranscriptDocument(transcription, fallbackText, date = new Date()) {
  let raw = null;
  if (transcription.rawJsonPath) {
    try {
      raw = parseJson(await readFile(transcription.rawJsonPath, 'utf8'), null);
    } catch {
      raw = null;
    }
  }

  if (!raw?.segments?.length) {
    return `${formatChineseDateTime(date)}|${formatDuration(0)}\n\n关键词:\n\n文字记录:\n${fallbackText.trim()}\n`;
  }

  const segments = raw.segments;
  const duration =
    raw.videos?.reduce((sum, video) => sum + (Number(video.duration) || 0), 0) ||
    Number(raw.raw_asr?.duration) ||
    Number(segments.at(-1)?.end) ||
    0;
  const plainText = segments.map((segment) => segment.text || '').join('\n');
  const keywords = extractKeywords(plainText);
  const lines = [
    `${formatChineseDateTime(date)}|${formatDuration(duration)}`,
    '',
    '关键词:',
    keywords.join('、'),
    '',
    '文字记录:',
  ];

  for (const segment of segments) {
    const text = String(segment.text || '').trim();
    if (!text) continue;
    lines.push(`${normalizeSpeakerName(segment.speaker)} ${formatTranscriptTime(segment.start)} `);
    lines.push(text);
    lines.push('');
  }

  return `${lines.join('\n').trimEnd()}\n`;
}

async function saveTranscript(messageId, text, fileName) {
  await mkdir(transcriptsDir, { recursive: true });
  const filePath = path.join(transcriptsDir, fileName || `${messageId}.txt`);
  await writeFile(filePath, text, 'utf8');
  return filePath;
}

function buildTranscriptFileName(date, senderName, originalStem) {
  const timestamp = formatFileTimestamp(date);
  const base = safeNamePart(`${timestamp}-${senderName}-${originalStem}-逐字稿`, '逐字稿');
  return `${base}.txt`;
}

async function uploadImFile(filePath, fileName) {
  const fileStat = await stat(filePath);
  if (fileStat.size > MAX_FEISHU_UPLOAD_BYTES) {
    throw new Error(`FEISHU_FILE_TOO_LARGE:${fileStat.size}`);
  }

  const resp = await client.im.v1.file.create({
    data: {
      file_type: 'stream',
      file_name: fileName,
      file: createReadStream(filePath),
    },
  });

  if (!resp?.file_key) {
    throw new Error('飞书文件上传成功但没有返回 file_key。');
  }

  return resp.file_key;
}

async function replyFile(messageId, filePath, fileName) {
  const fileKey = await uploadImFile(filePath, fileName);
  await client.im.v1.message.reply({
    path: { message_id: messageId },
    data: {
      msg_type: 'file',
      content: JSON.stringify({ file_key: fileKey }),
    },
  });
}

async function processAudioMessage(message, sender) {
  const attachment = getAttachment(message);
  if (!attachment) return;

  console.log(`收到音频/媒体消息：${message.message_id}，发送人：${sender?.name || '未知'} (${sender?.id || 'no-id'})`);
  await replyText(message.message_id, '收到录音了，我开始转写。', sender);

  const filePath = await downloadMessageResource(message, attachment, sender);
  const fileStat = await stat(filePath);
  console.log(`已下载到 ${filePath}，大小 ${fileStat.size} bytes`);

  if (TRANSCRIBE_PROVIDER === 'openai' && fileStat.size > OPENAI_UPLOAD_LIMIT_BYTES) {
    await replyText(
      message.message_id,
      '这条录音已经下载成功，但超过 OpenAI 单次上传大小限制。后续需要加一个自动切分步骤再转写。',
      sender
    );
    return;
  }

  let transcription;
  try {
    transcription = await transcribeAudio(filePath, message.message_id);
  } catch (error) {
    if (error.message === 'OPENAI_API_KEY_MISSING') {
      await replyText(
        message.message_id,
        '录音已经下载成功。本地还没配置 OpenAI API Key，填好 .env 里的 OPENAI_API_KEY 后重启机器人，就可以自动转写。',
        sender
      );
      return;
    }
    throw error;
  }

  const text = transcription.text || '';
  if (!text.trim()) {
    await replyText(message.message_id, '转写完成，但没有识别到可用文本。', sender);
    return;
  }

  const senderName = safeNamePart(sender?.name);
  const originalStem = stemOf(attachment.fileName);
  const audioDate = messageDate(message);
  const transcriptFileName = buildTranscriptFileName(audioDate, senderName, originalStem);
  const transcriptDocument = await buildTranscriptDocument(transcription, text, audioDate);
  const transcriptPath = await saveTranscript(message.message_id, transcriptDocument, transcriptFileName);
  if (transcription.outputDir) {
    await writeFile(path.join(transcription.outputDir, transcriptFileName), transcriptDocument, 'utf8');
  }
  console.log(`逐字稿已保存到 ${transcriptPath}`);
  await replyText(message.message_id, '转写完成，逐字稿文件已生成。', sender);
  await replyFile(message.message_id, transcriptPath, transcriptFileName);
}

async function processTextMessage(message, sender) {
  const content = parseJson(message.content);
  const text = String(content.text || '').trim().toLowerCase();

  if (!['ping', '测试', 'help', '帮助'].includes(text)) return;

  await replyText(
    message.message_id,
    '我在线。把录音发到这个会话里，我会下载音频并转成逐字稿。',
    sender
  );
}

async function processMessage(data) {
  const message = getMessage(data);
  if (!message?.message_id) {
    console.log('收到无法识别的事件：', JSON.stringify(data));
    return;
  }

  const sender = await resolveSenderName(getSender(data), message);

  if (seenMessageIds.has(message.message_id)) return;
  seenMessageIds.add(message.message_id);

  try {
    if (message.message_type === 'text') {
      await processTextMessage(message, sender);
      return;
    }

    await processAudioMessage(message, sender);
  } catch (error) {
    console.error(`处理消息失败：${message.message_id}`, error);
    await replyText(message.message_id, '这条消息处理失败了，我已经在本地日志里记录错误。', sender);
  }
}

const eventDispatcher = new Lark.EventDispatcher({}).register({
  'im.message.receive_v1': async (data) => {
    setImmediate(() => {
      processMessage(data).catch((error) => {
        console.error('后台处理事件失败：', error);
      });
    });
  },
});

console.log('正在启动飞书机器人长连接...');
console.log(`进程 PID：${process.pid}`);
console.log(`配置目录：${rootDir}`);
console.log(`发送人别名数量：${senderNameAliases.size}`);
console.log('提示：在飞书里发送“测试”或“ping”可以检查机器人是否在线。');

wsClient.start({ eventDispatcher });
