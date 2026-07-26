import * as Lark from '@larksuiteoapi/node-sdk';
import dotenv from 'dotenv';
import OpenAI from 'openai';
import { TosClient, TosClientError, TosServerError } from '@volcengine/tos-sdk';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { copyFile, mkdir, readFile, stat, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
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
  VOLCENGINE_LARK_MINUTES_API_KEY,
  VOLCENGINE_LARK_MINUTES_APP_KEY,
  VOLCENGINE_LARK_MINUTES_ACCESS_KEY,
  VOLCENGINE_LARK_MINUTES_FILE_SOURCE = 'tos',
  VOLCENGINE_LARK_MINUTES_KEEP_ORIGINAL_MEDIA = 'false',
  VOLCENGINE_LARK_MINUTES_PUBLIC_BASE_URL,
  VOLCENGINE_LARK_MINUTES_RESOURCE_ID = 'volc.lark.minutes',
  VOLCENGINE_LARK_MINUTES_SUBMIT_URL = 'https://openspeech.bytedance.com/api/v3/auc/lark/submit',
  VOLCENGINE_LARK_MINUTES_QUERY_URL = 'https://openspeech.bytedance.com/api/v3/auc/lark/query',
  VOLCENGINE_LARK_MINUTES_SOURCE_LANG = 'zh_cn',
  VOLCENGINE_LARK_MINUTES_FILE_SERVER_HOST = '0.0.0.0',
  VOLCENGINE_LARK_MINUTES_FILE_SERVER_PORT = '8787',
  VOLCENGINE_LARK_MINUTES_POLL_INTERVAL_MS = '30000',
  VOLCENGINE_LARK_MINUTES_POLL_TIMEOUT_MS = '7200000',
  VOLCENGINE_LARK_MINUTES_ALL_ACTIVATE = 'false',
  VOLCENGINE_LARK_MINUTES_SPEAKER_IDENTIFICATION = 'true',
  VOLCENGINE_LARK_MINUTES_NUMBER_OF_SPEAKER = '0',
  VOLCENGINE_LARK_MINUTES_SPEAKER_COUNT_RULES = '',
  VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_FALLBACK = 'true',
  VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_MAX_SPEAKERS = '6',
  VOLCENGINE_LARK_MINUTES_NEED_WORD_TIME_SERIES = 'false',
  VOLCENGINE_LARK_MINUTES_HOT_WORDS = '',
  VOLCENGINE_LARK_MINUTES_ENABLE_SUMMARY = 'true',
  VOLCENGINE_LARK_MINUTES_ENABLE_CHAPTER = 'false',
  VOLCENGINE_LARK_MINUTES_ENABLE_INFO_EXTRACTION = 'false',
  VOLCENGINE_LARK_MINUTES_INFO_EXTRACTION_TYPES = 'todo_list,question_answer',
  VOLCENGINE_TOS_ACCESS_KEY_ID,
  VOLCENGINE_TOS_SECRET_ACCESS_KEY,
  VOLCENGINE_TOS_STS_TOKEN,
  VOLCENGINE_TOS_REGION,
  VOLCENGINE_TOS_ENDPOINT,
  VOLCENGINE_TOS_BUCKET,
  VOLCENGINE_TOS_PREFIX = 'feishu-ai-coach/audio',
  VOLCENGINE_TOS_PRESIGNED_EXPIRES_SECONDS = '21600',
  VOLCENGINE_TOS_DELETE_AFTER_TRANSCRIBE = 'true',
  VOLCENGINE_TOS_SECURE,
  VOLCENGINE_TOS_ENABLE_CRC = 'false',
  RAW_MATERIAL_SYNC_ENABLED = 'true',
  RAW_MATERIAL_REPO_DIR = path.resolve(rootDir, '../BL71_AI4Beauty/raw_material'),
  RAW_MATERIAL_DAILY_DIR_SUFFIX = '录音+逐字稿',
  RAW_MATERIAL_GIT_PULL_REBASE = 'true',
  RAW_MATERIAL_GIT_PUSH = 'true',
  RAW_MATERIAL_MAX_FILE_BYTES = '100000000',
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
const VOLCENGINE_AUDIO_EXTENSIONS = new Set(['.mp3', '.wav', '.aac', '.flac', '.ogg']);
const VOLCENGINE_VIDEO_EXTENSIONS = new Set(['.mp4', '.avi', '.mkv', '.mov', '.flv', '.wmv']);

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
let volcengineTosClient = null;

function parseJson(raw, fallback = {}) {
  if (!raw) return fallback;
  try {
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

function parseBoolean(raw, fallback = false) {
  if (raw === undefined || raw === null || raw === '') return fallback;
  return ['1', 'true', 'yes', 'y', 'on'].includes(String(raw).trim().toLowerCase());
}

function parseInteger(raw, fallback) {
  const value = Number.parseInt(String(raw), 10);
  return Number.isFinite(value) ? value : fallback;
}

function sleep(ms) {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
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

function feishuErrorPayload(error) {
  return error?.response?.data || error?.data || null;
}

function isFeishuMessageWithdrawnError(error) {
  return Number(feishuErrorPayload(error)?.code) === 230011;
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

function runProcess(command, args, label, options = {}) {
  return new Promise((resolve, reject) => {
    console.log(`${label}：${command} ${args.join(' ')}`);
    const child = spawn(command, args, {
      cwd: options.cwd || rootDir,
      env: process.env,
    });

    let stderr = '';
    child.stdout.on('data', (data) => {
      process.stdout.write(`[${label}] ${data}`);
    });
    child.stderr.on('data', (data) => {
      stderr += data.toString();
      process.stderr.write(`[${label}] ${data}`);
    });
    child.on('error', reject);
    child.on('close', (code) => {
      if (code === 0) {
        resolve();
        return;
      }
      reject(new Error(`${label}失败，退出码 ${code}。\n${stderr}`));
    });
  });
}

function runCommand(command, args, label, options = {}) {
  return new Promise((resolve, reject) => {
    console.log(`${label}：${command} ${args.join(' ')}`);
    const child = spawn(command, args, {
      cwd: options.cwd || rootDir,
      env: process.env,
    });

    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (data) => {
      stdout += data.toString();
    });
    child.stderr.on('data', (data) => {
      stderr += data.toString();
    });
    child.on('error', reject);
    child.on('close', (code) => {
      resolve({
        code,
        stdout,
        stderr,
      });
    });
  });
}

async function runGit(args, options = {}) {
  const result = await runCommand('git', args, 'raw-material-git', {
    cwd: options.cwd || RAW_MATERIAL_REPO_DIR,
  });

  if (result.code !== 0 && !options.allowFailure) {
    throw new Error(`Git 命令失败：git ${args.join(' ')}\n${result.stderr || result.stdout}`);
  }

  return result;
}

function runLocalTranscriber(inputFilePath, outputDir, workDir, options = {}) {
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
  ];

  if (options.numSpeakers) {
    args.push('--num-speakers', String(options.numSpeakers));
  }
  if (options.maxSpeakers) {
    args.push('--max-speakers', String(options.maxSpeakers));
  }
  args.push('--force');

  return runProcess(runner, args, 'local-transcriber', { cwd: LOCAL_TRANSCRIBER_ROOT });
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

function isVolcengineProvider() {
  return ['volc_lark_minutes', 'doubao_lark_minutes', 'doubao_minutes', 'doubao'].includes(TRANSCRIBE_PROVIDER);
}

function volcengineFileSource() {
  return String(VOLCENGINE_LARK_MINUTES_FILE_SOURCE || 'tos')
    .trim()
    .toLowerCase();
}

function isVolcenginePublicBaseUrlSource() {
  return ['public_base_url', 'public-url', 'local_server', 'local-server'].includes(volcengineFileSource());
}

function requireVolcengineConfig() {
  const missing = [];
  if (!VOLCENGINE_LARK_MINUTES_API_KEY) {
    if (!VOLCENGINE_LARK_MINUTES_APP_KEY) missing.push('VOLCENGINE_LARK_MINUTES_APP_KEY');
    if (!VOLCENGINE_LARK_MINUTES_ACCESS_KEY) missing.push('VOLCENGINE_LARK_MINUTES_ACCESS_KEY');
  }

  const fileSource = volcengineFileSource();
  if (fileSource === 'tos') {
    if (!VOLCENGINE_TOS_ACCESS_KEY_ID) missing.push('VOLCENGINE_TOS_ACCESS_KEY_ID');
    if (!VOLCENGINE_TOS_SECRET_ACCESS_KEY) missing.push('VOLCENGINE_TOS_SECRET_ACCESS_KEY');
    if (!VOLCENGINE_TOS_REGION) missing.push('VOLCENGINE_TOS_REGION');
    if (!VOLCENGINE_TOS_ENDPOINT) missing.push('VOLCENGINE_TOS_ENDPOINT');
    if (!VOLCENGINE_TOS_BUCKET) missing.push('VOLCENGINE_TOS_BUCKET');
  } else if (isVolcenginePublicBaseUrlSource()) {
    if (!VOLCENGINE_LARK_MINUTES_PUBLIC_BASE_URL) missing.push('VOLCENGINE_LARK_MINUTES_PUBLIC_BASE_URL');
  } else {
    throw new Error(`VOLCENGINE_CONFIG_INVALID:VOLCENGINE_LARK_MINUTES_FILE_SOURCE=${VOLCENGINE_LARK_MINUTES_FILE_SOURCE}`);
  }

  if (missing.length > 0) {
    throw new Error(`VOLCENGINE_CONFIG_MISSING:${missing.join(',')}`);
  }
}

function buildPublicFileUrl(filePath) {
  requireVolcengineConfig();
  const baseUrl = VOLCENGINE_LARK_MINUTES_PUBLIC_BASE_URL.replace(/\/+$/, '');
  return `${baseUrl}/public-files/${encodeURIComponent(path.basename(filePath))}`;
}

function normalizeTosEndpoint(endpoint) {
  return String(endpoint || '')
    .trim()
    .replace(/^https?:\/\//i, '')
    .replace(/\/+$/, '');
}

function tosUsesSecureEndpoint(endpoint) {
  if (VOLCENGINE_TOS_SECURE !== undefined && VOLCENGINE_TOS_SECURE !== '') {
    return parseBoolean(VOLCENGINE_TOS_SECURE, true);
  }
  return !String(endpoint || '').trim().toLowerCase().startsWith('http://');
}

function normalizeTosPrefix(prefix) {
  return String(prefix || '')
    .trim()
    .replace(/^\/+|\/+$/g, '')
    .replace(/\/{2,}/g, '/');
}

function getVolcengineTosClient() {
  if (volcengineTosClient) return volcengineTosClient;

  volcengineTosClient = new TosClient({
    accessKeyId: VOLCENGINE_TOS_ACCESS_KEY_ID,
    accessKeySecret: VOLCENGINE_TOS_SECRET_ACCESS_KEY,
    stsToken: VOLCENGINE_TOS_STS_TOKEN || undefined,
    region: VOLCENGINE_TOS_REGION,
    endpoint: normalizeTosEndpoint(VOLCENGINE_TOS_ENDPOINT),
    bucket: VOLCENGINE_TOS_BUCKET,
    secure: tosUsesSecureEndpoint(VOLCENGINE_TOS_ENDPOINT),
    enableCRC: parseBoolean(VOLCENGINE_TOS_ENABLE_CRC, false),
    userAgentProductName: 'feishu-ai-coach',
  });

  return volcengineTosClient;
}

function formatTosError(error) {
  if (error instanceof TosServerError) {
    return `TOS 服务错误：${error.code || '-'} ${error.message || ''}，HTTP ${error.statusCode || '-'}，RequestId=${error.requestId || '-'}`;
  }
  if (error instanceof TosClientError) {
    return `TOS 客户端错误：${error.message || error}`;
  }
  return error?.message || String(error);
}

function buildTosObjectKey(filePath, messageId) {
  const prefix = normalizeTosPrefix(VOLCENGINE_TOS_PREFIX);
  const now = new Date();
  const dayPath = formatFileDatePath(now);
  const safeMessageId = safeNamePart(messageId, 'message');
  const objectName = `${formatFileTimestamp(now)}-${safeMessageId}-${safeNamePart(path.basename(filePath), 'audio')}`;
  return [prefix, dayPath, objectName].filter(Boolean).join('/');
}

function presignedUrlExpiresSeconds() {
  const value = parseInteger(VOLCENGINE_TOS_PRESIGNED_EXPIRES_SECONDS, 21600);
  return Math.min(Math.max(value, 1), 604800);
}

async function uploadVolcengineTosFile(filePath, messageId) {
  const tosClient = getVolcengineTosClient();
  const bucket = VOLCENGINE_TOS_BUCKET;
  const key = buildTosObjectKey(filePath, messageId);
  const expires = presignedUrlExpiresSeconds();

  try {
    await tosClient.putObjectFromFile({
      bucket,
      key,
      filePath,
      contentType: contentTypeFor(filePath),
    });
  } catch (error) {
    throw new Error(formatTosError(error));
  }

  const url = tosClient.getPreSignedUrl({
    bucket,
    key,
    method: 'GET',
    expires,
    response: {
      contentType: contentTypeFor(filePath),
      contentDisposition: `attachment; filename="${encodeURIComponent(path.basename(filePath))}"`,
    },
  });

  return {
    kind: 'tos',
    url,
    bucket,
    key,
    expires,
  };
}

async function deleteVolcengineTosObject(fileRef) {
  if (fileRef?.kind !== 'tos') return;
  if (!parseBoolean(VOLCENGINE_TOS_DELETE_AFTER_TRANSCRIBE, true)) return;

  try {
    await getVolcengineTosClient().deleteObject({
      bucket: fileRef.bucket,
      key: fileRef.key,
    });
    console.log(`已清理 TOS 临时音频：tos://${fileRef.bucket}/${fileRef.key}`);
  } catch (error) {
    console.warn(`清理 TOS 临时音频失败：${formatTosError(error)}`);
  }
}

async function createVolcengineInputFileUrl(filePath, messageId) {
  requireVolcengineConfig();
  if (volcengineFileSource() === 'tos') {
    const fileRef = await uploadVolcengineTosFile(filePath, messageId);
    console.log(`已上传音频到 TOS：tos://${fileRef.bucket}/${fileRef.key}，临时 URL 有效期 ${fileRef.expires} 秒`);
    return fileRef;
  }

  const url = buildPublicFileUrl(filePath);
  return {
    kind: 'public_base_url',
    url,
  };
}

async function prepareVolcengineMediaFile(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  if (parseBoolean(VOLCENGINE_LARK_MINUTES_KEEP_ORIGINAL_MEDIA, false)) {
    const fileType = VOLCENGINE_VIDEO_EXTENSIONS.has(ext) ? 'video' : 'audio';
    console.log(`豆包语音妙记保留原始媒体文件：${path.basename(filePath)}，FileType=${fileType}`);
    return { filePath, fileType };
  }

  if (VOLCENGINE_AUDIO_EXTENSIONS.has(ext)) {
    return { filePath, fileType: 'audio' };
  }
  if (VOLCENGINE_VIDEO_EXTENSIONS.has(ext)) {
    return { filePath, fileType: 'video' };
  }

  if (ext === '.m4a') {
    const remuxedPath = path.join(downloadsDir, `${path.parse(filePath).name}-doubao.aac`);
    try {
      await runProcess(
        'ffmpeg',
        ['-y', '-i', filePath, '-vn', '-c:a', 'copy', remuxedPath],
        'doubao-audio-remux'
      );
      return { filePath: remuxedPath, fileType: 'audio' };
    } catch (error) {
      console.warn(`m4a 无损重封装失败，改用高质量 MP3 转换。`, error?.message || error);
    }
  }

  const convertedPath = path.join(downloadsDir, `${path.parse(filePath).name}-doubao.mp3`);
  await runProcess(
    'ffmpeg',
    [
      '-y',
      '-i',
      filePath,
      '-vn',
      '-codec:a',
      'libmp3lame',
      '-b:a',
      '192k',
      convertedPath,
    ],
    'doubao-audio-convert'
  );

  return { filePath: convertedPath, fileType: 'audio' };
}

function volcengineHeaders(requestId, includeSequence = false) {
  if (VOLCENGINE_LARK_MINUTES_API_KEY) {
    return {
      'Content-Type': 'application/json',
      'X-Api-Key': VOLCENGINE_LARK_MINUTES_API_KEY,
      'X-Api-Resource-Id': VOLCENGINE_LARK_MINUTES_RESOURCE_ID,
      'X-Api-Request-Id': requestId,
      ...(includeSequence ? { 'X-Api-Sequence': '-1' } : {}),
    };
  }

  return {
    'Content-Type': 'application/json',
    'X-Api-App-Key': VOLCENGINE_LARK_MINUTES_APP_KEY,
    'X-Api-Access-Key': VOLCENGINE_LARK_MINUTES_ACCESS_KEY,
    'X-Api-Resource-Id': VOLCENGINE_LARK_MINUTES_RESOURCE_ID,
    'X-Api-Request-Id': requestId,
    ...(includeSequence ? { 'X-Api-Sequence': '-1' } : {}),
  };
}

async function postVolcengineJson(url, body, requestId, includeSequence = false) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 10000);

  try {
    const resp = await fetch(url, {
      method: 'POST',
      headers: volcengineHeaders(requestId, includeSequence),
      body: JSON.stringify(body),
      signal: controller.signal,
    });
    const text = await resp.text();
    const json = parseJson(text, null);
    const apiStatusCode = resp.headers.get('x-api-status-code');
    const apiMessage = resp.headers.get('x-api-message');

    if (!resp.ok || (apiStatusCode && apiStatusCode !== '20000000')) {
      throw new Error(
        `豆包语音妙记请求失败：HTTP ${resp.status}，X-Api-Status-Code=${apiStatusCode || '-'}，X-Api-Message=${apiMessage || '-'}，body=${text}`
      );
    }

    if (!json) {
      throw new Error(`豆包语音妙记返回非 JSON：${text}`);
    }

    return json;
  } finally {
    clearTimeout(timeout);
  }
}

function volcengineInfoExtractionTypes() {
  return VOLCENGINE_LARK_MINUTES_INFO_EXTRACTION_TYPES.split(',')
    .map((item) => item.trim())
    .filter(Boolean);
}

function parseSpeakerCountValue(raw, fallback = 0) {
  const text = String(raw ?? '').trim().toLowerCase();
  if (!text || ['auto', '自动', 'unknown', '未知'].includes(text)) return 0;
  const value = Number.parseInt(text, 10);
  return Number.isFinite(value) && value >= 0 ? value : fallback;
}

function parseSpeakerCountRules(raw) {
  const text = String(raw || '').trim();
  if (!text) return [];

  return text
    .split(/[,\n;]/)
    .map((item) => item.trim())
    .filter(Boolean)
    .map((item) => {
      const separatorIndex = item.includes('=') ? item.indexOf('=') : item.indexOf(':');
      if (separatorIndex <= 0) return null;
      const keyword = item.slice(0, separatorIndex).trim();
      const count = parseSpeakerCountValue(item.slice(separatorIndex + 1), -1);
      if (!keyword || count < 0) return null;
      return { keyword, count };
    })
    .filter(Boolean);
}

function resolveVolcengineSpeakerCount(filePath) {
  const baseName = path.basename(filePath).toLowerCase();
  for (const rule of parseSpeakerCountRules(VOLCENGINE_LARK_MINUTES_SPEAKER_COUNT_RULES)) {
    if (baseName.includes(rule.keyword.toLowerCase())) {
      return {
        count: rule.count,
        source: `rule:${rule.keyword}`,
      };
    }
  }

  return {
    count: parseSpeakerCountValue(VOLCENGINE_LARK_MINUTES_NUMBER_OF_SPEAKER, 0),
    source: 'default',
  };
}

function formatSpeakerCountForLog(speakerCount) {
  return speakerCount === 0 ? '自动识别' : `${speakerCount} 人`;
}

function buildVolcengineSubmitBody(fileUrl, fileType, speakerCount = 0) {
  const enableSummary = parseBoolean(VOLCENGINE_LARK_MINUTES_ENABLE_SUMMARY, true);
  const enableChapter = parseBoolean(VOLCENGINE_LARK_MINUTES_ENABLE_CHAPTER, false);
  const enableInfoExtraction = parseBoolean(VOLCENGINE_LARK_MINUTES_ENABLE_INFO_EXTRACTION, false);
  const params = {
    AllActivate: parseBoolean(VOLCENGINE_LARK_MINUTES_ALL_ACTIVATE, false),
    SourceLang: VOLCENGINE_LARK_MINUTES_SOURCE_LANG,
    AudioTranscriptionEnable: true,
    AudioTranscriptionParams: {
      SpeakerIdentification: parseBoolean(VOLCENGINE_LARK_MINUTES_SPEAKER_IDENTIFICATION, true),
      NumberOfSpeaker: speakerCount,
      HotWords: VOLCENGINE_LARK_MINUTES_HOT_WORDS,
      NeedWordTimeSeries: parseBoolean(VOLCENGINE_LARK_MINUTES_NEED_WORD_TIME_SERIES, false),
    },
    TranslationEnable: false,
    TranslationParams: {
      TargetLang: VOLCENGINE_LARK_MINUTES_SOURCE_LANG,
    },
    InformationExtractionEnabled: enableInfoExtraction,
    InformationExtractionParams: {
      Types: enableInfoExtraction ? volcengineInfoExtractionTypes() : [],
    },
    SummarizationEnabled: enableSummary,
    SummarizationParams: {
      Types: enableSummary ? ['summary'] : [],
    },
    ChapterEnabled: enableChapter,
  };

  if (!enableSummary && !enableChapter && !enableInfoExtraction) {
    params.SummarizationEnabled = true;
    params.SummarizationParams.Types = ['summary'];
  }

  return {
    Input: {
      Offline: {
        FileURL: fileUrl,
        FileType: fileType,
      },
    },
    Params: params,
  };
}

async function submitVolcengineTask(fileUrl, fileType, speakerCount = 0) {
  const requestId = randomUUID();
  const body = buildVolcengineSubmitBody(fileUrl, fileType, speakerCount);
  const json = await postVolcengineJson(VOLCENGINE_LARK_MINUTES_SUBMIT_URL, body, requestId, true);
  const taskId = json?.Data?.TaskID;
  if (!taskId) {
    throw new Error(`豆包语音妙记提交成功但没有返回 TaskID：${JSON.stringify(json)}`);
  }
  return taskId;
}

async function queryVolcengineTask(taskId) {
  return postVolcengineJson(
    VOLCENGINE_LARK_MINUTES_QUERY_URL,
    { TaskID: taskId },
    taskId,
    false
  );
}

async function pollVolcengineTask(taskId, messageId = '') {
  const intervalMs = Math.max(30000, parseInteger(VOLCENGINE_LARK_MINUTES_POLL_INTERVAL_MS, 30000));
  const timeoutMs = Math.max(intervalMs, parseInteger(VOLCENGINE_LARK_MINUTES_POLL_TIMEOUT_MS, 7200000));
  const deadline = Date.now() + timeoutMs;
  const logPrefix = messageId ? `消息 ${messageId} ` : '';

  while (Date.now() < deadline) {
    const json = await queryVolcengineTask(taskId);
    const data = json?.Data || {};
    const status = data.Status;
    console.log(`${logPrefix}豆包语音妙记任务状态：${taskId} ${status || 'unknown'}`);

    if (status === 'success') return data;
    if (status === 'failed') {
      throw new Error(`豆包语音妙记任务失败：${data.ErrCode || '-'} ${data.ErrMessage || ''}`);
    }

    await sleep(intervalMs);
  }

  throw new Error(`豆包语音妙记任务超时：${taskId}`);
}

async function fetchVolcengineJsonFile(url) {
  const resp = await fetch(url);
  const text = await resp.text();
  if (!resp.ok) {
    throw new Error(`下载豆包语音妙记结果失败：HTTP ${resp.status} ${text}`);
  }
  const json = parseJson(text, null);
  if (!json) {
    throw new Error(`豆包语音妙记结果不是 JSON：${text.slice(0, 300)}`);
  }
  return json;
}

function volcengineSentenceToSegment(sentence) {
  const speakerId = sentence?.speaker?.id || sentence?.Speaker?.Id || 1;
  const speakerName = sentence?.speaker?.name || sentence?.Speaker?.Name || `说话人${speakerId}`;
  const startMs = Number(sentence?.start_time ?? sentence?.startTime ?? 0);
  const endMs = Number(sentence?.end_time ?? sentence?.endTime ?? startMs);
  return {
    start: startMs / 1000,
    end: Math.max(startMs, endMs) / 1000,
    speaker: speakerName || `说话人${speakerId}`,
    cluster: Number(speakerId) || 0,
    text: String(sentence?.content ?? sentence?.Content ?? '').trim(),
  };
}

function speakerDistribution(segments) {
  const counts = new Map();
  for (const segment of segments || []) {
    const speaker = normalizeSpeakerName(segment.speaker || '说话人1');
    counts.set(speaker, (counts.get(speaker) || 0) + 1);
  }
  return counts;
}

function shouldUseLocalDiarizationFallback(segments) {
  if (!parseBoolean(VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_FALLBACK, true)) return false;
  if (!segments?.length) return false;
  return speakerDistribution(segments).size <= 1;
}

function overlapDuration(a, b) {
  return Math.max(0, Math.min(a.end, b.end) - Math.max(a.start, b.start));
}

function midpoint(segment) {
  return (Number(segment.start) + Number(segment.end)) / 2;
}

function bestLocalSpeakerForSegment(segment, localSegments, fallbackSpeaker) {
  let bestSpeaker = fallbackSpeaker;
  let bestScore = 0;

  for (const localSegment of localSegments) {
    const score = overlapDuration(segment, localSegment);
    if (score > bestScore) {
      bestScore = score;
      bestSpeaker = localSegment.speaker;
    }
  }

  if (bestScore > 0) return bestSpeaker;

  const center = midpoint(segment);
  let nearestSpeaker = fallbackSpeaker;
  let nearestDistance = Infinity;
  for (const localSegment of localSegments) {
    const distance = Math.abs(midpoint(localSegment) - center);
    if (distance < nearestDistance) {
      nearestDistance = distance;
      nearestSpeaker = localSegment.speaker;
    }
  }

  return nearestDistance <= 3 ? nearestSpeaker : fallbackSpeaker;
}

function applyLocalSpeakersToVolcengineSegments(segments, localSegments) {
  const usefulLocalSegments = (localSegments || [])
    .filter((segment) => segment.text && segment.speaker && Number.isFinite(Number(segment.start)) && Number.isFinite(Number(segment.end)))
    .map((segment) => ({
      ...segment,
      start: Number(segment.start),
      end: Number(segment.end),
      speaker: normalizeSpeakerName(segment.speaker),
    }))
    .sort((a, b) => a.start - b.start);

  if (speakerDistribution(usefulLocalSegments).size <= 1) {
    return {
      applied: false,
      segments,
      localSpeakerCounts: Object.fromEntries(speakerDistribution(usefulLocalSegments)),
    };
  }

  let lastSpeaker = usefulLocalSegments[0]?.speaker || '说话人 1';
  const mergedSegments = segments.map((segment) => {
    const speaker = bestLocalSpeakerForSegment(segment, usefulLocalSegments, lastSpeaker);
    lastSpeaker = speaker || lastSpeaker;
    const match = String(lastSpeaker).match(/(\d+)/);
    return {
      ...segment,
      speaker: lastSpeaker,
      cluster: match ? Number(match[1]) : segment.cluster,
    };
  });

  return {
    applied: true,
    segments: mergedSegments,
    localSpeakerCounts: Object.fromEntries(speakerDistribution(usefulLocalSegments)),
  };
}

async function applyLocalDiarizationFallback(filePath, messageId, segments) {
  if (!shouldUseLocalDiarizationFallback(segments)) {
    return {
      applied: false,
      segments,
      reason: 'not_needed',
    };
  }

  const outputDir = path.join(transcriptsDir, messageId, 'local_diarization_fallback');
  const workDir = path.join(rootDir, '.local_transcription_work', `${messageId}-diarization`);
  await mkdir(outputDir, { recursive: true });
  await mkdir(workDir, { recursive: true });

  console.log(`消息 ${messageId} 豆包只返回一个说话人，启动本地声纹聚类兜底。`);
  await runLocalTranscriber(filePath, outputDir, workDir, {
    maxSpeakers: parseInteger(VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_MAX_SPEAKERS, 6),
  });

  const localRawJsonPath = path.join(outputDir, 'transcript_raw.json');
  const localRaw = parseJson(await readFile(localRawJsonPath, 'utf8'), null);
  const merged = applyLocalSpeakersToVolcengineSegments(segments, localRaw?.segments || []);
  console.log(
    `消息 ${messageId} 本地声纹聚类兜底：${merged.applied ? '已应用' : '未应用'}，分布 ${JSON.stringify(merged.localSpeakerCounts || {})}`
  );

  return {
    ...merged,
    reason: merged.applied ? 'doubao_single_speaker' : 'local_single_speaker',
    outputDir,
    rawJsonPath: localRawJsonPath,
  };
}

async function transcribeAudioVolcengine(filePath, messageId) {
  requireVolcengineConfig();
  const outputDir = path.join(transcriptsDir, messageId);
  await mkdir(outputDir, { recursive: true });

  const prepared = await prepareVolcengineMediaFile(filePath);
  const speakerCount = resolveVolcengineSpeakerCount(filePath);
  let fileRef = null;

  try {
    fileRef = await createVolcengineInputFileUrl(prepared.filePath, messageId);
    console.log(`消息 ${messageId} 提交豆包语音妙记音频 URL 来源：${fileRef.kind}`);
    console.log(
      `消息 ${messageId} 豆包语音妙记说话人数：${formatSpeakerCountForLog(speakerCount.count)} (${speakerCount.source})`
    );
    const taskId = await submitVolcengineTask(fileRef.url, prepared.fileType, speakerCount.count);
    console.log(`消息 ${messageId} 豆包语音妙记 TaskID：${taskId}`);

    const taskData = await pollVolcengineTask(taskId, messageId);
    const resultUrl = taskData?.Result?.AudioTranscriptionFile;
    if (!resultUrl) {
      throw new Error(`豆包语音妙记任务成功但没有 AudioTranscriptionFile：${JSON.stringify(taskData)}`);
    }

    const sentences = await fetchVolcengineJsonFile(resultUrl);
    const sentenceList = Array.isArray(sentences) ? sentences : [];
    let segments = sentenceList.map(volcengineSentenceToSegment).filter((segment) => segment.text);
    const localDiarizationFallback = await applyLocalDiarizationFallback(filePath, messageId, segments);
    if (localDiarizationFallback.applied) {
      segments = localDiarizationFallback.segments;
    }
    const duration = segments.length ? Math.max(...segments.map((segment) => segment.end)) : 0;
    const transcriptText = segments
      .map((segment) => `${normalizeSpeakerName(segment.speaker)} ${formatTranscriptTime(segment.start)}\n${segment.text}`)
      .join('\n\n');
    const rawPayload = {
      created_at: new Date().toISOString(),
      engine: 'doubao voice minutes',
      task_id: taskId,
      input_file: filePath,
      prepared_file: prepared.filePath,
      input_file_url_source: fileRef.kind,
      speaker_count: speakerCount,
      local_diarization_fallback: {
        applied: Boolean(localDiarizationFallback.applied),
        reason: localDiarizationFallback.reason,
        output_dir: localDiarizationFallback.outputDir || null,
        raw_json_path: localDiarizationFallback.rawJsonPath || null,
        local_speaker_counts: localDiarizationFallback.localSpeakerCounts || null,
      },
      tos_object: fileRef.kind === 'tos' ? { bucket: fileRef.bucket, key: fileRef.key, expires: fileRef.expires } : null,
      volcengine_result: taskData,
      segments,
      raw_asr: {
        duration,
        segments: sentenceList,
      },
    };
    const rawJsonPath = path.join(outputDir, 'transcript_raw.json');

    await writeFile(path.join(outputDir, 'doubao_audio_transcription.json'), JSON.stringify(sentenceList, null, 2), 'utf8');
    await writeFile(path.join(outputDir, 'doubao_query_result.json'), JSON.stringify(taskData, null, 2), 'utf8');
    await writeFile(rawJsonPath, JSON.stringify(rawPayload, null, 2), 'utf8');
    await writeFile(path.join(outputDir, 'transcript.txt'), `${transcriptText}\n`, 'utf8');

    return {
      text: `${transcriptText}\n`,
      outputDir,
      rawJsonPath,
    };
  } finally {
    await deleteVolcengineTosObject(fileRef);
  }
}

async function transcribeAudio(filePath, messageId) {
  if (TRANSCRIBE_PROVIDER === 'openai') {
    return transcribeAudioOpenAI(filePath);
  }
  if (isVolcengineProvider()) {
    return transcribeAudioVolcengine(filePath, messageId);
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

function formatFileDatePath(date = new Date()) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(date);
  const get = (type) => parts.find((part) => part.type === type)?.value || '00';
  return `${get('year')}/${get('month')}/${get('day')}`;
}

function formatCompactDate(date = new Date()) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(date);
  const get = (type) => parts.find((part) => part.type === type)?.value || '00';
  return `${get('year')}${get('month')}${get('day')}`;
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

function rawMaterialSyncEnabled() {
  return parseBoolean(RAW_MATERIAL_SYNC_ENABLED, true);
}

function rawMaterialDailyDir(date) {
  return path.join(
    RAW_MATERIAL_REPO_DIR,
    `${formatCompactDate(date)}${RAW_MATERIAL_DAILY_DIR_SUFFIX}`
  );
}

function rawMaterialRelativePath(filePath) {
  return path.relative(RAW_MATERIAL_REPO_DIR, filePath).replace(/\\/g, '/');
}

async function assertRawMaterialFileSize(filePath) {
  const maxBytes = parseInteger(RAW_MATERIAL_MAX_FILE_BYTES, 100000000);
  if (maxBytes <= 0) return;
  const fileStat = await stat(filePath);
  if (fileStat.size > maxBytes) {
    throw new Error(`RAW_MATERIAL_FILE_TOO_LARGE:${path.basename(filePath)}:${fileStat.size}:${maxBytes}`);
  }
}

async function copyRawMaterialFile(sourcePath, targetDir) {
  const targetPath = path.join(targetDir, path.basename(sourcePath));
  await copyFile(sourcePath, targetPath);
  return targetPath;
}

function buildRawMaterialCommitMessage(date, senderName, originalStem) {
  return `添加 ${formatCompactDate(date)} ${senderName} ${originalStem} 录音和逐字稿`;
}

async function syncRawMaterialToGithub(copiedPaths, date, senderName, originalStem) {
  const relativePaths = copiedPaths.map(rawMaterialRelativePath);
  await runGit(['add', '--', ...relativePaths]);

  const status = await runGit(['status', '--porcelain', '--', ...relativePaths]);
  if (!status.stdout.trim()) {
    return {
      committed: false,
      pushed: false,
      reason: 'no_changes',
    };
  }

  const commitMessage = buildRawMaterialCommitMessage(date, senderName, originalStem);
  await runGit(['commit', '-m', commitMessage, '--only', '--', ...relativePaths]);

  if (parseBoolean(RAW_MATERIAL_GIT_PULL_REBASE, true)) {
    await runGit(['pull', '--rebase', '--autostash']);
  }

  let pushed = false;
  if (parseBoolean(RAW_MATERIAL_GIT_PUSH, true)) {
    await runGit(['push']);
    pushed = true;
  }

  return {
    committed: true,
    pushed,
  };
}

async function archiveRawMaterial(audioPath, transcriptPath, date, senderName, originalStem) {
  if (!rawMaterialSyncEnabled()) return null;

  const repoStat = await stat(RAW_MATERIAL_REPO_DIR);
  if (!repoStat.isDirectory()) {
    throw new Error(`RAW_MATERIAL_REPO_NOT_DIRECTORY:${RAW_MATERIAL_REPO_DIR}`);
  }

  await assertRawMaterialFileSize(audioPath);
  await assertRawMaterialFileSize(transcriptPath);

  const targetDir = rawMaterialDailyDir(date);
  await mkdir(targetDir, { recursive: true });
  const copiedAudioPath = await copyRawMaterialFile(audioPath, targetDir);
  const copiedTranscriptPath = await copyRawMaterialFile(transcriptPath, targetDir);
  console.log(`已复制录音和逐字稿到 ${targetDir}`);

  const gitResult = await syncRawMaterialToGithub(
    [copiedAudioPath, copiedTranscriptPath],
    date,
    senderName,
    originalStem
  );

  return {
    targetDir,
    copiedAudioPath,
    copiedTranscriptPath,
    ...gitResult,
  };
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

function contentTypeFor(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  const types = {
    '.aac': 'audio/aac',
    '.avi': 'video/x-msvideo',
    '.flv': 'video/x-flv',
    '.flac': 'audio/flac',
    '.m4a': 'audio/mp4',
    '.mkv': 'video/x-matroska',
    '.mov': 'video/quicktime',
    '.mp3': 'audio/mpeg',
    '.mp4': 'video/mp4',
    '.ogg': 'audio/ogg',
    '.opus': 'audio/ogg',
    '.txt': 'text/plain; charset=utf-8',
    '.wav': 'audio/wav',
    '.webm': 'audio/webm',
    '.wmv': 'video/x-ms-wmv',
  };
  return types[ext] || 'application/octet-stream';
}

function startPublicFileServerIfNeeded() {
  if (!isVolcengineProvider() || !isVolcenginePublicBaseUrlSource()) return;

  const port = parseInteger(VOLCENGINE_LARK_MINUTES_FILE_SERVER_PORT, 8787);
  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
      if (!['GET', 'HEAD'].includes(req.method || '')) {
        res.writeHead(405);
        res.end('Method Not Allowed');
        return;
      }
      if (!url.pathname.startsWith('/public-files/')) {
        res.writeHead(404);
        res.end('Not Found');
        return;
      }

      const requestedName = decodeURIComponent(url.pathname.slice('/public-files/'.length));
      const safeBaseName = path.basename(requestedName);
      if (!safeBaseName || safeBaseName !== requestedName) {
        res.writeHead(400);
        res.end('Bad Request');
        return;
      }

      const filePath = path.join(downloadsDir, safeBaseName);
      const fileStat = await stat(filePath);
      res.writeHead(200, {
        'Content-Type': contentTypeFor(filePath),
        'Content-Length': String(fileStat.size),
        'Cache-Control': 'no-store',
      });

      if (req.method === 'HEAD') {
        res.end();
        return;
      }

      createReadStream(filePath).pipe(res);
    } catch {
      res.writeHead(404);
      res.end('Not Found');
    }
  });

  server.on('error', (error) => {
    console.error(`豆包语音妙记临时文件服务启动失败：${error.message}`);
  });

  server.listen(port, VOLCENGINE_LARK_MINUTES_FILE_SERVER_HOST, () => {
    console.log(`豆包语音妙记临时文件服务：http://${VOLCENGINE_LARK_MINUTES_FILE_SERVER_HOST}:${port}/public-files/<file>`);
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
    if (error.message?.startsWith('VOLCENGINE_CONFIG_MISSING:')) {
      const missing = error.message.split(':')[1];
      await replyText(
        message.message_id,
        `录音已经下载成功，但豆包语音妙记配置还没填完整，缺少：${missing}。`,
        sender
      );
      return;
    }
    if (error.message?.startsWith('VOLCENGINE_CONFIG_INVALID:')) {
      await replyText(
        message.message_id,
        `录音已经下载成功，但豆包语音妙记配置不正确：${error.message.split(':')[1]}。`,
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

  let rawMaterialResult = null;
  let rawMaterialError = null;
  try {
    rawMaterialResult = await archiveRawMaterial(
      filePath,
      transcriptPath,
      audioDate,
      senderName,
      originalStem
    );
    if (rawMaterialResult?.targetDir) {
      console.log(`录音和逐字稿已同步到 GitHub 工程目录：${rawMaterialResult.targetDir}`);
    }
  } catch (error) {
    rawMaterialError = error;
    console.error('同步录音和逐字稿到 GitHub 失败：', error);
  }

  const completionText = rawMaterialError
    ? '转写完成，逐字稿文件已生成；但同步 GitHub 失败，我已在本地日志里记录错误。'
    : rawMaterialResult?.pushed
      ? '转写完成，逐字稿文件已生成，并已同步到 GitHub。'
      : '转写完成，逐字稿文件已生成。';
  await replyText(message.message_id, completionText, sender);
  await replyFile(message.message_id, transcriptPath, transcriptFileName);
}

async function processTextMessage(message, sender) {
  const content = parseJson(message.content);
  const text = String(content.text || '').trim().toLowerCase();

  if (!['ping', '测试', 'help', '帮助'].includes(text)) return;

  await replyText(
    message.message_id,
    '我在线。把录音发到这个会话里，我会下载音频、转成逐字稿，并归档到 GitHub。',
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
    if (isFeishuMessageWithdrawnError(error)) {
      console.warn(`消息已撤回，跳过处理：${message.message_id}`);
      return;
    }
    console.error(`处理消息失败：${message.message_id}`, error);
    try {
      await replyText(message.message_id, '这条消息处理失败了，我已经在本地日志里记录错误。', sender);
    } catch (replyError) {
      if (isFeishuMessageWithdrawnError(replyError)) {
        console.warn(`消息已撤回，无法回复失败提示：${message.message_id}`);
        return;
      }
      throw replyError;
    }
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
console.log(`转写后端：${TRANSCRIBE_PROVIDER}`);
if (isVolcengineProvider()) {
  console.log(`豆包语音妙记文件来源：${volcengineFileSource()}`);
  console.log(`豆包语音妙记保留原始媒体文件：${parseBoolean(VOLCENGINE_LARK_MINUTES_KEEP_ORIGINAL_MEDIA, false) ? '是' : '否'}`);
  console.log(`豆包语音妙记默认说话人数：${formatSpeakerCountForLog(parseSpeakerCountValue(VOLCENGINE_LARK_MINUTES_NUMBER_OF_SPEAKER, 0))}`);
}
console.log(`GitHub 归档：${rawMaterialSyncEnabled() ? RAW_MATERIAL_REPO_DIR : '未启用'}`);
console.log('提示：在飞书里发送“测试”或“ping”可以检查机器人是否在线。');

startPublicFileServerIfNeeded();
wsClient.start({ eventDispatcher });
