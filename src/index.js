import * as Lark from '@larksuiteoapi/node-sdk';
import axios from 'axios';
import dotenv from 'dotenv';
import FormData from 'form-data';
import OpenAI from 'openai';
import { TosClient, TosClientError, TosServerError } from '@volcengine/tos-sdk';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { copyFile, mkdir, open, readFile, readdir, stat, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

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
  PROCESSING_CONCURRENCY = '1',
  PROCESSING_RECENT_AUDIO_FALLBACK = 'true',
  PROCESSING_DEDUP_COMPLETED_WINDOW_MS = String(6 * 60 * 60 * 1000),
  PROCESSING_TASK_TIMEOUT_MS = String(45 * 60 * 1000),
  BATCH_SELECTION_MAX_ITEMS = '20',
  BATCH_SELECTION_EXPIRES_MS = String(24 * 60 * 60 * 1000),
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
  RAW_MATERIAL_UPLOAD_AUDIO = 'false',
  RAW_MATERIAL_REPO_DIR = path.resolve(rootDir, '../BL71_AI4Beauty/raw_material'),
  RAW_MATERIAL_DAILY_DIR_SUFFIX = '录音+逐字稿',
  RAW_MATERIAL_GIT_PULL_REBASE = 'true',
  RAW_MATERIAL_GIT_PUSH = 'true',
  RAW_MATERIAL_MAX_FILE_BYTES = '100000000',
  GIT_COMMAND_TIMEOUT_MS = '300000',
  FEISHU_OPEN_BASE_URL = 'https://open.feishu.cn',
  FEISHU_MINUTES_USER_ACCESS_TOKEN,
  FEISHU_MINUTES_REFRESH_TOKEN,
  FEISHU_MINUTES_DRIVE_FOLDER_TOKEN = '',
  FEISHU_MINUTES_DRIVE_PARENT_TYPE = 'explorer',
  FEISHU_MINUTES_POLL_INTERVAL_MS = '5000',
  FEISHU_MINUTES_POLL_TIMEOUT_MS = '7200000',
  FEISHU_MINUTES_UPLOAD_MAX_BYTES = String(6 * 1024 * 1024 * 1024),
  FEISHU_MINUTES_WEB_UPLOAD_ENABLED = 'true',
  FEISHU_MINUTES_WEB_COOKIE = '',
  FEISHU_MINUTES_WEB_BASE_URL = 'https://meetings.feishu.cn',
  FEISHU_MINUTES_SPACE_BASE_URL = 'https://internal-api-space.feishu.cn',
  FEISHU_MINUTES_WEB_UPLOAD_BLOCK_BYTES = String(4 * 1024 * 1024),
  FEISHU_MINUTES_WEB_UPLOAD_LANGUAGE = 'mixed',
  BL71_REPO_DIR = path.resolve(rootDir, '../BL71_AI4Beauty'),
  AI_ANALYSIS_ENABLED = 'true',
  SERVICE_ANALYSIS_PROVIDER = 'codex',
  SERVICE_ANALYSIS_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/美容师服务分析_prompt.md'),
  SERVICE_ANALYSIS_EXPERIMENTS_DIR = path.resolve(rootDir, '../BL71_AI4Beauty/experiments'),
  SERVICE_ANALYSIS_DAILY_DIR_SUFFIX = '美容师服务分析',
  PROFILE_UPDATE_ENABLED = 'true',
  PROFILE_UPDATE_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/美容师画像和客户画像更新_prompt.md'),
  PROFILE_UPDATE_TIMEOUT_MS = '900000',
  PROFILE_UPDATE_MAX_CONTEXT_CHARS = '120000',
  XIAOMIAN_AO_ENABLED = 'true',
  XIAOMIAN_AO_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/小棉袄_标准_prompt.md'),
  XIAOMIAN_AO_OUTPUTS_DIR = path.resolve(rootDir, '../BL71_AI4Beauty/outputs/a_小棉袄'),
  XIAOMIAN_AO_TIMEOUT_MS = '600000',
  XIAOMIAN_AO_MAX_CONTEXT_CHARS = '100000',
  XIAOMIAN_AO_SEARCH_FILE_LIMIT = '20',
  CODEX_CLI_PATH = '/opt/homebrew/bin/codex',
  CODEX_MODEL = 'gpt-5.5',
  CODEX_REASONING_EFFORT = 'xhigh',
  CODEX_SERVICE_TIER = 'priority',
  CODEX_TIMEOUT_MS = '1800000',
  WORKBUDDY_NODE_PATH = '/Users/qin.yu/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/bin/node',
  WORKBUDDY_CLI_PATH = '/Applications/WorkBuddy.app/Contents/Resources/app.asar.unpacked/cli/bin/codebuddy',
  WORKBUDDY_MODEL = '',
  WORKBUDDY_MAX_TURNS = '1',
  WORKBUDDY_TIMEOUT_MS = '1800000',
  ANALYSIS_SCREENSHOT_CHROME_PATH = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  ANALYSIS_SCREENSHOT_WIDTH = '1280',
  ANALYSIS_SCREENSHOT_QUALITY = '82',
  ANALYSIS_SCREENSHOT_MAX_BYTES = '10000000',
  EXPERIMENTS_GIT_PULL_REBASE = 'true',
  EXPERIMENTS_GIT_PUSH = 'true',
} = process.env;

const OPENAI_UPLOAD_LIMIT_BYTES = 25 * 1024 * 1024;
const FEISHU_DRIVE_SINGLE_UPLOAD_LIMIT_BYTES = 20 * 1024 * 1024;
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
const senderNameLookupWarnings = new Set();
let volcengineTosClient = null;
let feishuMinutesTokenCache = null;
let githubSyncQueue = Promise.resolve();
const processingConcurrency = Math.max(1, parseInteger(PROCESSING_CONCURRENCY, 1));
const processingQueue = [];
const activeProcessingTasks = new Map();
const processingTaskMessageIds = new Set();
const recentlyCompletedProcessing = new Map();
const processingQueueStatePath = path.join(rootDir, 'data', 'processing-queue.json');
const processingCompletedDedupWindowMs = Math.max(
  0,
  parseInteger(PROCESSING_DEDUP_COMPLETED_WINDOW_MS, 6 * 60 * 60 * 1000)
);
const processingTaskTimeoutMs = Math.max(0, parseInteger(PROCESSING_TASK_TIMEOUT_MS, 45 * 60 * 1000));
const gitCommandTimeoutMs = Math.max(0, parseInteger(GIT_COMMAND_TIMEOUT_MS, 300000));
const batchSelectionMaxItems = Math.max(1, parseInteger(BATCH_SELECTION_MAX_ITEMS, 20));
const batchSelectionExpiresMs = Math.max(0, parseInteger(BATCH_SELECTION_EXPIRES_MS, 24 * 60 * 60 * 1000));
const batchSelections = new Map();
const batchSelectionStatePath = path.join(rootDir, 'data', 'batch-selections.json');
let activeProcessingCount = 0;
let processingTaskSeq = 0;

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

function createProcessingTaskTimeoutError(taskContext, stage = '') {
  const error = new Error('PROCESSING_TASK_TIMEOUT');
  error.processingTimeout = true;
  error.taskId = taskContext?.taskId;
  error.messageId = taskContext?.messageId;
  error.stage = stage;
  error.timeoutMs = taskContext?.timeoutMs || processingTaskTimeoutMs;
  return error;
}

function isProcessingTaskTimeoutError(error) {
  return Boolean(error?.processingTimeout || error?.message === 'PROCESSING_TASK_TIMEOUT');
}

function remainingProcessingMs(taskContext, fallback = 0) {
  if (!taskContext?.deadline) return fallback;
  return Math.max(0, taskContext.deadline - Date.now());
}

function throwIfProcessingTaskExpired(taskContext, stage = '') {
  if (!taskContext?.timeoutMs) return;
  if (taskContext.signal?.aborted || remainingProcessingMs(taskContext, 0) <= 0) {
    throw createProcessingTaskTimeoutError(taskContext, stage);
  }
}

function timeoutForProcessingStep(baseTimeoutMs, taskContext, stage = '') {
  const base = Math.max(0, parseInteger(baseTimeoutMs, 0));
  if (!taskContext?.timeoutMs) return base;
  throwIfProcessingTaskExpired(taskContext, stage);
  const remainingMs = remainingProcessingMs(taskContext, base || taskContext.timeoutMs);
  return base > 0 ? Math.min(base, remainingMs) : remainingMs;
}

function requestOptionsForProcessingTask(taskContext, stage) {
  if (!taskContext) return {};
  return {
    signal: taskContext.signal,
    createAbortError: () => createProcessingTaskTimeoutError(taskContext, stage),
  };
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

function compactAliasKey(value) {
  return String(value || '').trim().replace(/\s+/g, '');
}

function getSenderAlias(sender, cacheKey) {
  const keys = [
    sender?.id,
    cacheKey,
    sender?.name,
    compactAliasKey(sender?.name),
  ].filter(Boolean);

  for (const key of keys) {
    const aliasName = senderNameAliases.get(key);
    if (aliasName) return aliasName;
  }

  return '';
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

function isPlaceholderSenderName(name, senderId = '') {
  const text = String(name || '').trim();
  if (!text) return true;
  if (senderId && text === senderId) return true;
  if (/^用户\s*\d{4,}$/.test(text)) return true;
  if (/^user\s*\d{4,}$/i.test(text)) return true;
  if (/^(?:ou|on|oc|u)_[A-Za-z0-9_-]{8,}$/.test(text)) return true;
  return false;
}

function isUsableSenderName(name, senderId = '') {
  return !isPlaceholderSenderName(name, senderId);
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
    hasRealName: isUsableSenderName(eventName, fallbackName),
  };
}

function senderFromMessageItem(item) {
  const sender = item?.sender || {};
  const senderId = sender.sender_id || {};
  const fallbackId = senderId.open_id || senderId.user_id || senderId.union_id || sender.id || '';
  const fallbackName = fallbackId || '用户';

  return {
    id: fallbackId,
    idType: senderId.open_id || sender.id ? 'open_id' : senderId.user_id ? 'user_id' : 'union_id',
    name: sender.sender_name || sender.name || fallbackName,
    hasRealName: isUsableSenderName(sender.sender_name || sender.name, fallbackId),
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

function memberMatchesSender(member, sender) {
  const ids = [
    member?.member_id,
    member?.open_id,
    member?.user_id,
    member?.union_id,
    member?.member_id?.open_id,
    member?.member_id?.user_id,
    member?.member_id?.union_id,
  ].filter(Boolean).map(String);
  return ids.includes(String(sender?.id || ''));
}

function nameFromChatMember(member, sender) {
  const candidates = [
    member?.name,
    member?.member_name,
    member?.display_name,
    member?.nickname,
    member?.tenant_name,
  ];
  return candidates.find((name) => isUsableSenderName(name, sender?.id)) || '';
}

async function getSenderNameFromChatMember(message, sender) {
  const chatId = chatIdOf(message);
  if (!chatId || !sender?.id) return '';

  try {
    let pageToken = undefined;
    do {
      const resp = await client.im.v1.chatMembers.get({
        path: { chat_id: chatId },
        params: {
          member_id_type: sender.idType || 'open_id',
          page_size: 100,
          page_token: pageToken,
        },
      });
      const items = resp?.data?.items || [];
      const matched = items.find((member) => memberMatchesSender(member, sender));
      const name = nameFromChatMember(matched, sender);
      if (name) return name;

      pageToken = resp?.data?.page_token || resp?.data?.next_page_token;
      if (!resp?.data?.has_more) pageToken = undefined;
    } while (pageToken);
  } catch (error) {
    const payload = error?.response?.data;
    const code = payload?.code || error?.code || 'unknown';
    const warnKey = `chat-member-name:${code}`;
    if (!senderNameLookupWarnings.has(warnKey)) {
      senderNameLookupWarnings.add(warnKey);
      console.warn('无法通过群成员名片读取发送人名称。', payload || error?.message || error);
    }
  }

  return '';
}

function cacheResolvedSenderName(cacheKey, sender, name) {
  if (!isUsableSenderName(name, sender?.id)) return null;
  senderNameCache.set(cacheKey, name);
  return { ...sender, name, hasRealName: true };
}

async function resolveSenderName(sender, message = null) {
  if (!sender?.id) return sender;
  const cacheKey = `${sender.idType}:${sender.id}`;
  const aliasName = getSenderAlias(sender, cacheKey);
  if (aliasName) {
    senderNameCache.set(cacheKey, aliasName);
    return { ...sender, name: aliasName, hasRealName: true };
  }

  if (senderNameCache.has(cacheKey)) {
    return { ...sender, name: senderNameCache.get(cacheKey) };
  }

  const eventName = cacheResolvedSenderName(cacheKey, sender, sender.hasRealName ? sender.name : '');
  if (eventName) {
    return eventName;
  }

  if (message?.message_id) {
    const messageSenderName = await getSenderNameFromMessage(message.message_id);
    const resolvedFromMessage = cacheResolvedSenderName(cacheKey, sender, messageSenderName);
    if (resolvedFromMessage) {
      return resolvedFromMessage;
    }

    const chatMemberName = await getSenderNameFromChatMember(message, sender);
    const resolvedFromChatMember = cacheResolvedSenderName(cacheKey, sender, chatMemberName);
    if (resolvedFromChatMember) {
      return resolvedFromChatMember;
    }
  }

  try {
    const resp = await client.contact.v3.user.get({
      path: { user_id: sender.id },
      params: { user_id_type: sender.idType },
    });
    const name = resp?.data?.user?.name || resp?.data?.user?.nickname;
    const resolvedFromContact = cacheResolvedSenderName(cacheKey, sender, name);
    if (resolvedFromContact) {
      return resolvedFromContact;
    }
  } catch (error) {
    const payload = error?.response?.data;
    const code = payload?.code || error?.code || 'unknown';
    const warnKey = `contact-name:${code}`;
    if (!senderNameLookupWarnings.has(warnKey)) {
      senderNameLookupWarnings.add(warnKey);
      console.warn(`无法通过通讯录读取发送人名称。`, payload || error?.message || error);
    }
  }

  if (isPlaceholderSenderName(sender.name, sender.id)) {
    const warnKey = `placeholder-name:${sender.id}`;
    if (!senderNameLookupWarnings.has(warnKey)) {
      senderNameLookupWarnings.add(warnKey);
      console.warn(`发送人 ${sender.id} 只拿到占位名：${sender.name || '空'}。可以在 FEISHU_SENDER_NAME_ALIASES 里配置本地别名。`);
    }
  }

  return { ...sender, hasRealName: false };
}

async function getMessageItem(messageId) {
  const resp = await client.im.v1.message.get({
    path: { message_id: messageId },
    params: {
      user_id_type: 'open_id',
      with_sender_name: true,
    },
  });
  return resp?.data?.items?.[0] || null;
}

function normalizeFetchedMessage(item) {
  if (!item) return null;
  return {
    ...item,
    message_id: item.message_id || item.messageId,
    message_type: item.message_type || item.messageType || item.msg_type,
    content: item.content || item.body?.content,
    create_time: item.create_time || item.createTime,
    chat_id: item.chat_id || item.chatId,
  };
}

function chatIdOf(message) {
  return message?.chat_id || message?.chatId || '';
}

function messageTimeSeconds(message) {
  let createTime = Number(message?.create_time || message?.createTime || 0);
  if (createTime <= 0) return Math.floor(Date.now() / 1000);
  if (createTime > 1_000_000_000_000) {
    createTime = Math.floor(createTime / 1000);
  }
  return Math.floor(createTime);
}

function collectReferencedMessageIds(message) {
  const content = parseJson(message?.content, {});
  const candidates = [
    message?.parent_id,
    message?.parentId,
    message?.parent_message_id,
    message?.reply_to_message_id,
    message?.quote_message_id,
    content.parent_id,
    content.parentId,
    content.parent_message_id,
    content.reply_to_message_id,
    content.quote_message_id,
    content.message_id,
    message?.root_id,
    message?.rootId,
    content.root_id,
    content.rootId,
  ];

  return [...new Set(candidates.filter((id) => id && id !== message?.message_id))];
}

function isManualProcessCommand(text) {
  const normalized = String(text || '')
    .replace(/<at\b[^>]*>.*?<\/at>/g, '')
    .replace(/\s+/g, '')
    .toLowerCase();
  if (!normalized) return false;

  return [
    '处理',
    '补处理',
    '重新处理',
    '重跑',
    '分析',
    '分析一下',
    '转写',
    '重新转写',
    '帮我处理',
    '帮忙处理',
  ].some((keyword) => normalized.includes(keyword));
}

function isForceProcessCommand(text) {
  const normalized = String(text || '')
    .replace(/<at\b[^>]*>.*?<\/at>/g, '')
    .replace(/\s+/g, '')
    .toLowerCase();
  return ['重新处理', '重新转写', '重跑'].some((keyword) => normalized.includes(keyword));
}

function parseBatchSelectionCommand(text) {
  const normalized = String(text || '')
    .replace(/<at\b[^>]*>.*?<\/at>/g, '')
    .replace(/\s+/g, '')
    .toLowerCase();
  if (!normalized) return null;
  if (!/(批量|清单|选中|选择|待处理|指定)/.test(normalized)) return null;
  if (/(最近|前面|上面)\d{0,2}条/.test(normalized)) return null;

  if (/(清空|取消|重置)/.test(normalized) && /(批量|清单|选择|选中|待处理)/.test(normalized)) {
    return { action: 'clear' };
  }
  if (/(查看|看看|列表|清单|有哪些)/.test(normalized) && /(批量|清单|选择|选中|待处理)/.test(normalized)) {
    return { action: 'list' };
  }
  if (/(开始|执行|处理|跑|提交)/.test(normalized) && /(清单|选中|选择|指定|待处理)/.test(normalized)) {
    return { action: 'start', force: isForceProcessCommand(text) };
  }
  if (/(移出|删除|去掉|取消选中|不处理)/.test(normalized) && /(批量|清单|选择|选中|待处理|这条)/.test(normalized)) {
    return { action: 'remove' };
  }
  if (/(加入|添加|选中|选择|标记|放入)/.test(normalized) && /(批量|清单|待处理|这条|指定)/.test(normalized)) {
    return { action: 'add' };
  }

  return null;
}

function extractExplicitMessageIds(text) {
  return [...new Set(String(text || '').match(/\bom_[A-Za-z0-9_-]{8,}\b/g) || [])];
}

function cleanCommandText(text) {
  return String(text || '')
    .replace(/<at\b[^>]*>.*?<\/at>/g, '')
    .replace(/ai\s*coach/ig, '')
    .trim();
}

function formatDateLabel(date) {
  const y = date.getFullYear();
  const m = String(date.getMonth() + 1).padStart(2, '0');
  const d = String(date.getDate()).padStart(2, '0');
  return `${y}-${m}-${d}`;
}

function parseCommandDateSpec(text, now = new Date()) {
  const raw = cleanCommandText(text);
  const makeDate = (year, month, day, matchedText) => {
    const date = new Date(Number(year), Number(month) - 1, Number(day), 0, 0, 0, 0);
    if (!Number.isFinite(date.getTime())) return null;
    if (date.getFullYear() !== Number(year) || date.getMonth() !== Number(month) - 1 || date.getDate() !== Number(day)) {
      return null;
    }
    const end = new Date(date);
    end.setDate(end.getDate() + 1);
    return {
      startTime: Math.floor(date.getTime() / 1000),
      endTime: Math.floor(end.getTime() / 1000),
      date,
      label: formatDateLabel(date),
      matchedText,
    };
  };

  let match = raw.match(/(20\d{2})[-/.年](\d{1,2})[-/.月](\d{1,2})日?/);
  if (match) return makeDate(match[1], match[2], match[3], match[0]);

  match = raw.match(/\b(20\d{2})(\d{2})(\d{2})\b/);
  if (match) return makeDate(match[1], match[2], match[3], match[0]);

  match = raw.match(/(\d{1,2})月(\d{1,2})日?/);
  if (match) {
    let year = now.getFullYear();
    const dateInfo = makeDate(year, match[1], match[2], match[0]);
    if (dateInfo && dateInfo.date.getTime() > now.getTime() + 24 * 60 * 60 * 1000) {
      year -= 1;
    }
    return makeDate(year, match[1], match[2], match[0]);
  }

  const relativeMap = [
    ['前天', 2],
    ['昨天', 1],
    ['今天', 0],
  ];
  for (const [keyword, offsetDays] of relativeMap) {
    if (!raw.includes(keyword)) continue;
    const date = new Date(now.getFullYear(), now.getMonth(), now.getDate(), 0, 0, 0, 0);
    date.setDate(date.getDate() - offsetDays);
    const end = new Date(date);
    end.setDate(end.getDate() + 1);
    return {
      startTime: Math.floor(date.getTime() / 1000),
      endTime: Math.floor(end.getTime() / 1000),
      date,
      label: formatDateLabel(date),
      matchedText: keyword,
    };
  }

  return null;
}

function knownSenderNamesForCommand() {
  return [...new Set([...senderNameAliases.values()].filter(Boolean))]
    .sort((a, b) => String(b).length - String(a).length);
}

function extractSenderQueryFromCommand(text, dateInfo) {
  const raw = cleanCommandText(text);
  const compactRaw = compactAliasKey(raw);
  for (const name of knownSenderNamesForCommand()) {
    if (compactRaw.includes(compactAliasKey(name))) return name;
  }

  let cleaned = raw;
  if (dateInfo?.matchedText) cleaned = cleaned.replace(dateInfo.matchedText, ' ');
  cleaned = cleaned
    .replace(/批量|处理|分析|转写|补处理|重新|重跑|录音|音频|飞书妙记|妙记|文字记录|文稿|逐字稿/g, ' ')
    .replace(/某个|某人|某一|日期|指定|所有|全部|发送|发的|发了|的|在|日|月|年|最近|条|个|最多|不超过/g, ' ')
    .replace(/[0-9A-Za-z_\-/:：.,，。()\[\]【】"'“”]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  const match = cleaned.match(/[\u4e00-\u9fff]{1,8}/);
  return match?.[0] || '';
}

function parseSenderDateBatchCommand(text) {
  const normalized = compactAliasKey(cleanCommandText(text)).toLowerCase();
  if (!normalized) return null;
  if (!/(处理|分析|转写|补处理|重跑|重新处理|重新转写)/.test(normalized)) return null;
  if (!/(录音|音频|妙记|文字记录|逐字稿|文稿)/.test(normalized)) return null;

  const dateInfo = parseCommandDateSpec(text);
  if (!dateInfo) return null;
  const senderQuery = extractSenderQueryFromCommand(text, dateInfo);
  if (!senderQuery) return null;

  const countMatch = normalized.match(/(?:最多|前)?(\d{1,2})条/) || normalized.match(/(\d{1,2})个/);
  const limit = countMatch ? Math.min(Math.max(parseInteger(countMatch[1], 50), 1), 50) : 50;

  return {
    ...dateInfo,
    senderQuery,
    limit,
    force: isForceProcessCommand(text),
  };
}

function parseBatchProcessCommand(text) {
  const normalized = String(text || '')
    .replace(/<at\b[^>]*>.*?<\/at>/g, '')
    .replace(/\s+/g, '')
    .toLowerCase();
  if (!normalized) return null;
  if (parseCommandDateSpec(text)) return null;
  if (!/(批量|最近|多条|前面|上面)/.test(normalized)) return null;
  if (!/(处理|分析|转写|补处理|重跑|重新处理|重新转写)/.test(normalized)) return null;

  const countMatch = normalized.match(/(?:最近|前面|上面)?(\d{1,2})条/) || normalized.match(/(\d{1,2})个/);
  const hoursMatch = normalized.match(/(\d{1,3})(?:小时|h)/);
  const requestedLimit = countMatch ? parseInteger(countMatch[1], 5) : 5;
  const requestedHours = hoursMatch ? parseInteger(hoursMatch[1], 24) : 24;

  return {
    limit: Math.min(Math.max(requestedLimit, 1), 20),
    lookbackHours: Math.min(Math.max(requestedHours, 1), 168),
    force: isForceProcessCommand(text),
    sameSenderOnly: /(同一个人|同一人|同发送人|同用户|这个人|该用户|这个用户)/.test(normalized),
  };
}

async function getReferencedProcessableMessage(message, options = {}) {
  const referencedMessageIds = collectReferencedMessageIds(message);
  for (const messageId of referencedMessageIds) {
    try {
      const item = await getMessageItem(messageId);
      const referencedMessage = normalizeFetchedMessage(item);
      const kind = referencedMessage ? processableMessageKind(referencedMessage) : null;
      if (referencedMessage && kind) {
        const referencedSender = await resolveSenderName(senderFromMessageItem(item), referencedMessage);
        return {
          message: referencedMessage,
          sender: referencedSender,
          kind,
        };
      }
      if (referencedMessage) {
        console.log(
          `被引用消息不是可处理录音/妙记/文字记录：${messageId}，类型=${referencedMessage.message_type || 'unknown'}，content=${String(referencedMessage.content || '').slice(0, 200)}`
        );
      }
    } catch (error) {
      console.warn(`无法读取被引用消息 ${messageId}：`, error?.response?.data || error?.message || error);
    }
  }

  if (referencedMessageIds.length) {
    console.log('手动补处理检测到了明确引用，但引用内容不是可处理录音/飞书妙记/文字记录，不再使用最近录音兜底。');
    return null;
  }

  if (options.allowRecentFallback === false) {
    return null;
  }

  if (!parseBoolean(PROCESSING_RECENT_AUDIO_FALLBACK, true)) {
    return null;
  }

  const recentAudio = await findRecentAudioMessageBefore(message);
  if (recentAudio) return { ...recentAudio, kind: 'audio' };

  console.log(
    `手动补处理没有匹配到录音/妙记/文字记录。消息结构：${JSON.stringify({
      message_id: message?.message_id,
      message_type: message?.message_type,
      chat_id: chatIdOf(message),
      parent_id: message?.parent_id,
      root_id: message?.root_id,
      content: parseJson(message?.content, {}),
    }).slice(0, 1000)}`
  );
  return null;
}

async function findRecentAudioMessageBefore(message) {
  const chatId = chatIdOf(message);
  if (!chatId) return null;

  const endTime = messageTimeSeconds(message);
  const startTime = Math.max(0, endTime - 24 * 60 * 60);
  const tryParamsList = [
    {
      container_id_type: 'chat',
      container_id: chatId,
      start_time: String(startTime),
      end_time: String(endTime),
      sort_type: 'ByCreateTimeDesc',
      page_size: 50,
      with_sender_name: true,
    },
    {
      container_id_type: 'chat',
      container_id: chatId,
      start_time: String(startTime),
      end_time: String(endTime),
      sort_type: 'ByCreateTimeAsc',
      page_size: 50,
      with_sender_name: true,
    },
  ];

  for (const params of tryParamsList) {
    try {
      const resp = await client.im.v1.message.list({
        params,
      });
      const items = resp?.data?.items || [];
      const orderedItems = params.sort_type === 'ByCreateTimeAsc' ? [...items].reverse() : items;
      console.log(`手动补处理历史兜底：查询到 ${items.length} 条消息，chat_id=${chatId}`);

      for (const item of orderedItems) {
        const candidate = normalizeFetchedMessage(item);
        if (!candidate?.message_id || candidate.message_id === message.message_id) continue;
        if (!getAttachment(candidate)) continue;

        const candidateSender = await resolveSenderName(senderFromMessageItem(item), candidate);
        console.log(`手动补处理历史兜底命中录音：${candidate.message_id}，发送人：${candidateSender?.name || '未知'}`);
        return {
          message: candidate,
          sender: candidateSender,
        };
      }
    } catch (error) {
      console.warn(`手动补处理历史兜底查询失败：`, error?.response?.data || error?.message || error);
    }
  }

  return null;
}

function senderDedupeKey(sender) {
  if (sender?.id) return `${sender.idType || 'open_id'}:${sender.id}`;
  return compactAliasKey(sender?.name || '');
}

function processableMessageLabel(message, kind) {
  if (kind === 'audio') {
    return getAttachment(message)?.fileName || '录音';
  }
  if (kind === 'transcript_document') {
    return extractFeishuTranscriptDocument(message)?.title || '文字记录';
  }
  const minuteShare = extractFeishuMinuteShare(message);
  return minuteShare?.title || '飞书妙记';
}

function batchSelectionKey(message, sender) {
  return `${chatIdOf(message) || 'no-chat'}:${senderDedupeKey(sender) || 'unknown-user'}`;
}

function isBatchSelectionEntryExpired(entry) {
  if (batchSelectionExpiresMs <= 0) return false;
  const addedAt = Date.parse(entry?.addedAt || '');
  if (!Number.isFinite(addedAt)) return false;
  return Date.now() - addedAt > batchSelectionExpiresMs;
}

function normalizeBatchSelectionEntries(entries) {
  return (entries || []).filter((entry) => {
    if (!entry?.message?.message_id || !entry.kind) return false;
    if (isBatchSelectionEntryExpired(entry)) return false;
    return Boolean(processableMessageKind(entry.message));
  });
}

function getBatchSelection(key) {
  const existing = normalizeBatchSelectionEntries(batchSelections.get(key) || []);
  batchSelections.set(key, existing);
  return existing;
}

function setBatchSelection(key, entries) {
  batchSelections.set(key, normalizeBatchSelectionEntries(entries));
}

function formatBatchSelectionLines(entries, maxLines = 10) {
  return entries.slice(0, maxLines).map((entry, index) => {
    return `${index + 1}. ${entry.sender?.name || '未知'} - ${entry.label || processableMessageLabel(entry.message, entry.kind)}`;
  });
}

async function persistBatchSelections() {
  try {
    const selections = {};
    for (const [key, entries] of batchSelections.entries()) {
      const normalized = normalizeBatchSelectionEntries(entries);
      if (normalized.length) selections[key] = normalized;
    }
    await mkdir(path.dirname(batchSelectionStatePath), { recursive: true });
    await writeFile(
      batchSelectionStatePath,
      `${JSON.stringify({ updatedAt: new Date().toISOString(), selections }, null, 2)}\n`,
      'utf8'
    );
  } catch (error) {
    console.error('保存批量处理清单失败：', error);
  }
}

async function restoreBatchSelections() {
  try {
    const raw = await readFile(batchSelectionStatePath, 'utf8');
    const state = parseJson(raw, {});
    const selections = state?.selections && typeof state.selections === 'object' ? state.selections : {};
    let restoredCount = 0;
    for (const [key, entries] of Object.entries(selections)) {
      const normalized = normalizeBatchSelectionEntries(entries);
      if (!normalized.length) continue;
      batchSelections.set(key, normalized);
      restoredCount += normalized.length;
    }
    if (restoredCount) {
      console.log(`已恢复批量处理清单 ${batchSelections.size} 组，共 ${restoredCount} 条。`);
      await persistBatchSelections();
    }
  } catch (error) {
    if (error?.code !== 'ENOENT') {
      console.error('恢复批量处理清单失败：', error);
    }
  }
}

async function findRecentProcessableMessagesBefore(message, options = {}) {
  const chatId = chatIdOf(message);
  if (!chatId) return [];

  const limit = Math.min(Math.max(parseInteger(options.limit, 5), 1), 20);
  const lookbackHours = Math.min(Math.max(parseInteger(options.lookbackHours, 24), 1), 168);
  const endTime = messageTimeSeconds(message);
  const startTime = Math.max(0, endTime - lookbackHours * 60 * 60);
  const results = [];
  const seenIds = new Set([message.message_id]);
  let pageToken = '';
  let anchorSenderKey = '';

  for (let page = 0; page < 10 && results.length < limit; page += 1) {
    try {
      const params = {
        container_id_type: 'chat',
        container_id: chatId,
        start_time: String(startTime),
        end_time: String(endTime),
        sort_type: 'ByCreateTimeDesc',
        page_size: 50,
        with_sender_name: true,
        ...(pageToken ? { page_token: pageToken } : {}),
      };
      const resp = await client.im.v1.message.list({ params });
      const items = resp?.data?.items || [];
      console.log(`批量处理历史查询：第 ${page + 1} 页 ${items.length} 条消息，chat_id=${chatId}`);

      for (const item of items) {
        const candidate = normalizeFetchedMessage(item);
        if (!candidate?.message_id || seenIds.has(candidate.message_id)) continue;
        seenIds.add(candidate.message_id);

        const kind = processableMessageKind(candidate);
        if (!kind) continue;

        const candidateSender = await resolveSenderName(senderFromMessageItem(item), candidate);
        const candidateSenderKey = senderDedupeKey(candidateSender);
        if (options.sameSenderOnly) {
          if (!anchorSenderKey) anchorSenderKey = candidateSenderKey;
          if (candidateSenderKey !== anchorSenderKey) continue;
        }

        results.push({
          message: candidate,
          sender: candidateSender,
          kind,
          label: processableMessageLabel(candidate, kind),
        });
        if (results.length >= limit) break;
      }

      pageToken = resp?.data?.page_token || resp?.data?.next_page_token || resp?.data?.nextPageToken || '';
      if (!resp?.data?.has_more || !pageToken) break;
    } catch (error) {
      console.warn('批量处理历史查询失败：', error?.response?.data || error?.message || error);
      break;
    }
  }

  return results;
}

function senderNameCandidates(sender) {
  const cacheKey = sender?.id ? `${sender.idType || 'open_id'}:${sender.id}` : '';
  return [
    sender?.name,
    sender?.id,
    cacheKey,
    getSenderAlias(sender, cacheKey),
  ].filter(Boolean);
}

function senderMatchesQuery(sender, query) {
  const compactQuery = compactAliasKey(query);
  if (!compactQuery) return false;
  return senderNameCandidates(sender).some((candidate) => {
    const compactCandidate = compactAliasKey(candidate);
    if (!compactCandidate) return false;
    return compactCandidate === compactQuery
      || compactCandidate.includes(compactQuery)
      || compactQuery.includes(compactCandidate);
  });
}

async function findProcessableMessagesBySenderAndDate(message, command) {
  const chatId = chatIdOf(message);
  if (!chatId) return [];

  const limit = Math.min(Math.max(parseInteger(command.limit, 50), 1), 50);
  const results = [];
  const seenIds = new Set([message.message_id]);
  let pageToken = '';

  for (let page = 0; page < 20 && results.length < limit; page += 1) {
    try {
      const params = {
        container_id_type: 'chat',
        container_id: chatId,
        start_time: String(command.startTime),
        end_time: String(command.endTime),
        sort_type: 'ByCreateTimeAsc',
        page_size: 50,
        with_sender_name: true,
        ...(pageToken ? { page_token: pageToken } : {}),
      };
      const resp = await client.im.v1.message.list({ params });
      const items = resp?.data?.items || [];
      console.log(
        `按人按日期批量查询：第 ${page + 1} 页 ${items.length} 条，日期=${command.label}，发送人=${command.senderQuery}`
      );

      for (const item of items) {
        const candidate = normalizeFetchedMessage(item);
        if (!candidate?.message_id || seenIds.has(candidate.message_id)) continue;
        seenIds.add(candidate.message_id);

        const kind = processableMessageKind(candidate);
        if (!kind) continue;

        const candidateSender = await resolveSenderName(senderFromMessageItem(item), candidate);
        if (!senderMatchesQuery(candidateSender, command.senderQuery)) continue;

        results.push({
          message: candidate,
          sender: candidateSender,
          kind,
          label: processableMessageLabel(candidate, kind),
        });
        if (results.length >= limit) break;
      }

      pageToken = resp?.data?.page_token || resp?.data?.next_page_token || resp?.data?.nextPageToken || '';
      if (!resp?.data?.has_more || !pageToken) break;
    } catch (error) {
      console.warn('按人按日期批量查询失败：', error?.response?.data || error?.message || error);
      break;
    }
  }

  return results;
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
    let settled = false;
    const timeoutMs = Math.max(0, parseInteger(options.timeoutMs, 0));
    const timer = timeoutMs > 0
      ? setTimeout(() => {
          if (settled) return;
          settled = true;
          child.kill('SIGTERM');
          reject(
            typeof options.createTimeoutError === 'function'
              ? options.createTimeoutError()
              : new Error(`${label}超时，已停止进程。`)
          );
        }, timeoutMs)
      : null;

    child.stdout.on('data', (data) => {
      process.stdout.write(`[${label}] ${data}`);
    });
    child.stderr.on('data', (data) => {
      stderr += data.toString();
      process.stderr.write(`[${label}] ${data}`);
    });
    child.on('error', (error) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      reject(error);
    });
    child.on('close', (code) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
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
      env: { ...process.env, ...(options.env || {}) },
    });

    let stdout = '';
    let stderr = '';
    let settled = false;
    const timeoutMs = Math.max(0, parseInteger(options.timeoutMs, 0));
    const timer = timeoutMs > 0
      ? setTimeout(() => {
          if (settled) return;
          settled = true;
          child.kill('SIGTERM');
          reject(
            typeof options.createTimeoutError === 'function'
              ? options.createTimeoutError()
              : new Error(`${label}超时，已停止进程。`)
          );
        }, timeoutMs)
      : null;

    child.stdout.on('data', (data) => {
      stdout += data.toString();
    });
    child.stderr.on('data', (data) => {
      stderr += data.toString();
    });
    child.on('error', (error) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      reject(error);
    });
    child.on('close', (code) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      resolve({
        code,
        stdout,
        stderr,
      });
    });
  });
}

function runCommandWithInput(command, args, label, options = {}) {
  return new Promise((resolve, reject) => {
    console.log(`${label}：${command} ${args.join(' ')}`);
    const child = spawn(command, args, {
      cwd: options.cwd || rootDir,
      env: { ...process.env, ...(options.env || {}) },
    });

    let stdout = '';
    let stderr = '';
    let settled = false;
    const timeoutMs = Math.max(0, parseInteger(options.timeoutMs, 0));
    const timer = timeoutMs > 0
      ? setTimeout(() => {
          if (settled) return;
          settled = true;
          child.kill('SIGTERM');
          reject(
            typeof options.createTimeoutError === 'function'
              ? options.createTimeoutError()
              : new Error(`${label}超时，已停止进程。`)
          );
        }, timeoutMs)
      : null;

    child.stdout.on('data', (data) => {
      stdout += data.toString();
    });
    child.stderr.on('data', (data) => {
      stderr += data.toString();
    });
    child.on('error', (error) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      reject(error);
    });
    child.on('close', (code) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (code === 0) {
        resolve({ code, stdout, stderr });
        return;
      }
      reject(new Error(`${label}失败，退出码 ${code}。\n${stderr || stdout}`));
    });

    if (options.input) {
      child.stdin.write(options.input);
    }
    child.stdin.end();
  });
}

async function runGit(args, options = {}) {
  const result = await runCommand('git', args, 'raw-material-git', {
    cwd: options.cwd || RAW_MATERIAL_REPO_DIR,
    timeoutMs: Math.max(0, parseInteger(options.timeoutMs, gitCommandTimeoutMs)),
  });

  if (result.code !== 0 && !options.allowFailure) {
    throw new Error(`Git 命令失败：git ${args.join(' ')}\n${result.stderr || result.stdout}`);
  }

  return result;
}

function runLocalTranscriber(inputFilePath, outputDir, workDir, options = {}) {
  const taskContext = options.taskContext;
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

  return runProcess(runner, args, 'local-transcriber', {
    cwd: LOCAL_TRANSCRIBER_ROOT,
    timeoutMs: timeoutForProcessingStep(0, taskContext, 'local_transcriber'),
    createTimeoutError: taskContext?.timeoutMs
      ? () => createProcessingTaskTimeoutError(taskContext, 'local_transcriber')
      : undefined,
  });
}

async function transcribeAudioLocal(filePath, messageId, options = {}) {
  const taskContext = options.taskContext;
  const outputDir = path.join(transcriptsDir, messageId);
  const workDir = path.join(rootDir, '.local_transcription_work', messageId);

  await mkdir(outputDir, { recursive: true });
  await mkdir(workDir, { recursive: true });
  throwIfProcessingTaskExpired(taskContext, 'local_transcriber');
  await runLocalTranscriber(filePath, outputDir, workDir, { taskContext });
  throwIfProcessingTaskExpired(taskContext, 'local_transcriber');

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

async function transcribeAudioOpenAI(filePath, options = {}) {
  if (!openai) {
    throw new Error('OPENAI_API_KEY_MISSING');
  }
  const taskContext = options.taskContext;
  throwIfProcessingTaskExpired(taskContext, 'openai_transcribe');

  const transcript = await openai.audio.transcriptions.create(
    {
      file: createReadStream(filePath),
      model: OPENAI_TRANSCRIBE_MODEL,
      language: TRANSCRIPT_LANGUAGE || undefined,
      prompt: TRANSCRIBE_PROMPT,
    },
    taskContext?.signal ? { signal: taskContext.signal } : undefined
  );
  throwIfProcessingTaskExpired(taskContext, 'openai_transcribe');

  return {
    text: transcript.text || '',
    outputDir: null,
    rawJsonPath: null,
  };
}

function isFeishuMinutesProvider() {
  return ['feishu_minutes', 'lark_minutes', 'feishu_miaoj', 'feishu'].includes(TRANSCRIBE_PROVIDER);
}

function feishuOpenApiUrl(apiPath) {
  return `${String(FEISHU_OPEN_BASE_URL || 'https://open.feishu.cn').replace(/\/+$/, '')}${apiPath}`;
}

function requireFeishuMinutesConfig() {
  const missing = [];
  if (!FEISHU_APP_ID) missing.push('FEISHU_APP_ID');
  if (!FEISHU_APP_SECRET) missing.push('FEISHU_APP_SECRET');
  if (!FEISHU_MINUTES_USER_ACCESS_TOKEN && !FEISHU_MINUTES_REFRESH_TOKEN) {
    missing.push('FEISHU_MINUTES_REFRESH_TOKEN');
  }
  if (missing.length > 0) {
    throw new Error(`FEISHU_MINUTES_CONFIG_MISSING:${missing.join(',')}`);
  }
}

async function upsertEnvValue(key, value) {
  if (!value) return;
  process.env[key] = value;
  const envPath = path.join(rootDir, '.env');

  try {
    const raw = await readFile(envPath, 'utf8');
    const lines = raw.split(/\n/);
    let found = false;
    const nextLines = lines.map((line) => {
      if (line.startsWith(`${key}=`)) {
        found = true;
        return `${key}=${value}`;
      }
      return line;
    });
    if (!found) {
      if (nextLines.at(-1) !== '') nextLines.push('');
      nextLines.push(`${key}=${value}`);
    }
    await writeFile(envPath, nextLines.join('\n'), 'utf8');
  } catch (error) {
    console.warn(`更新 .env 里的 ${key} 失败，请手动保存新的授权信息。`, error?.message || error);
  }
}

async function postFeishuOAuthForm(apiPath, values) {
  const resp = await fetch(feishuOpenApiUrl(apiPath), {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams(values),
  });
  const text = await resp.text();
  const json = parseJson(text, null);

  if (!resp.ok || !json || json.error || (Number(json.code || 0) !== 0 && !json.access_token)) {
    throw new Error(`飞书用户授权刷新失败：HTTP ${resp.status} ${text.slice(0, 500)}`);
  }

  return json;
}

async function refreshFeishuMinutesUserToken() {
  const refreshToken = feishuMinutesTokenCache?.refreshToken || FEISHU_MINUTES_REFRESH_TOKEN;
  if (!refreshToken) {
    if (FEISHU_MINUTES_USER_ACCESS_TOKEN) {
      feishuMinutesTokenCache = {
        accessToken: FEISHU_MINUTES_USER_ACCESS_TOKEN,
        refreshToken: '',
        expiresAt: 0,
      };
      return feishuMinutesTokenCache.accessToken;
    }
    throw new Error('FEISHU_MINUTES_CONFIG_MISSING:FEISHU_MINUTES_REFRESH_TOKEN');
  }

  const json = await postFeishuOAuthForm('/open-apis/authen/v2/oauth/token', {
    grant_type: 'refresh_token',
    refresh_token: refreshToken,
    client_id: FEISHU_APP_ID,
    client_secret: FEISHU_APP_SECRET,
  });

  const accessToken = json.access_token;
  if (!accessToken) {
    throw new Error(`飞书用户授权刷新成功但没有 access_token：${JSON.stringify(json)}`);
  }

  const nextRefreshToken = json.refresh_token || refreshToken;
  const expiresIn = parseInteger(json.expires_in, 7200);
  feishuMinutesTokenCache = {
    accessToken,
    refreshToken: nextRefreshToken,
    expiresAt: Date.now() + Math.max(60, expiresIn - 300) * 1000,
  };

  if (nextRefreshToken && nextRefreshToken !== FEISHU_MINUTES_REFRESH_TOKEN) {
    await upsertEnvValue('FEISHU_MINUTES_REFRESH_TOKEN', nextRefreshToken);
  }

  return accessToken;
}

async function getFeishuMinutesUserAccessToken() {
  requireFeishuMinutesConfig();
  if (feishuMinutesTokenCache?.accessToken) {
    if (feishuMinutesTokenCache.expiresAt === 0 || Date.now() < feishuMinutesTokenCache.expiresAt) {
      return feishuMinutesTokenCache.accessToken;
    }
  }
  return refreshFeishuMinutesUserToken();
}

function feishuApiError(message, payload, status = 0) {
  const error = new Error(message);
  error.feishuCode = Number(payload?.code);
  error.feishuPayload = payload;
  error.httpStatus = status;
  return error;
}

function isFeishuMinutesProcessingError(error) {
  return Number(error?.feishuCode) === 2091003;
}

function unwrapFeishuApiResponse(json, label, status = 200) {
  if (!json || typeof json !== 'object') {
    throw feishuApiError(`${label} 返回不是 JSON。`, json, status);
  }

  const code = Number(json.code || 0);
  if (code !== 0) {
    throw feishuApiError(`${label} 失败：${code} ${json.msg || json.message || ''}`, json, status);
  }

  return json.data || {};
}

async function feishuJsonRequest(method, apiPath, body, token, label, options = {}) {
  let resp;
  try {
    resp = await fetch(feishuOpenApiUrl(apiPath), {
      method,
      headers: {
        Authorization: `Bearer ${token}`,
        ...(body ? { 'Content-Type': 'application/json; charset=utf-8' } : {}),
      },
      ...(body ? { body: JSON.stringify(body) } : {}),
      signal: options.signal,
    });
  } catch (error) {
    if (options.signal?.aborted && typeof options.createAbortError === 'function') {
      throw options.createAbortError();
    }
    throw error;
  }
  const text = await resp.text();
  const json = parseJson(text, null);

  if (!resp.ok) {
    throw feishuApiError(`${label} 失败：HTTP ${resp.status} ${text.slice(0, 500)}`, json, resp.status);
  }

  return unwrapFeishuApiResponse(json, label, resp.status);
}

async function feishuMultipartRequest(apiPath, form, token, label, options = {}) {
  try {
    const resp = await axios.post(feishuOpenApiUrl(apiPath), form, {
      headers: {
        Authorization: `Bearer ${token}`,
        ...form.getHeaders(),
      },
      maxBodyLength: Infinity,
      maxContentLength: Infinity,
      signal: options.signal,
      validateStatus: () => true,
    });
    if (resp.status < 200 || resp.status >= 300) {
      throw feishuApiError(`${label} 失败：HTTP ${resp.status} ${JSON.stringify(resp.data).slice(0, 500)}`, resp.data, resp.status);
    }
    return unwrapFeishuApiResponse(resp.data, label, resp.status);
  } catch (error) {
    if (error.feishuPayload) throw error;
    if (options.signal?.aborted && typeof options.createAbortError === 'function') {
      throw options.createAbortError();
    }
    throw new Error(`${label} 网络请求失败：${error.message || error}`);
  }
}

function appendDriveUploadBaseFields(form, fileName, fileSize) {
  form.append('file_name', fileName);
  form.append('parent_type', FEISHU_MINUTES_DRIVE_PARENT_TYPE || 'explorer');
  form.append('parent_node', FEISHU_MINUTES_DRIVE_FOLDER_TOKEN || '');
  form.append('size', String(fileSize));
}

async function uploadFeishuDriveFileAll(filePath, fileName, fileSize, token, options = {}) {
  const form = new FormData();
  appendDriveUploadBaseFields(form, fileName, fileSize);
  form.append('file', createReadStream(filePath), {
    filename: fileName,
    contentType: contentTypeFor(filePath),
    knownLength: fileSize,
  });
  const data = await feishuMultipartRequest('/open-apis/drive/v1/files/upload_all', form, token, '飞书云空间上传文件', options);
  const fileToken = data.file_token;
  if (!fileToken) {
    throw new Error(`飞书云空间上传成功但没有返回 file_token：${JSON.stringify(data)}`);
  }
  return {
    file_token: fileToken,
    version: data.version || data.data_version || '',
  };
}

function parseFeishuUploadSession(data) {
  const uploadId = String(data.upload_id || '');
  const blockSize = Number(data.block_size || 0);
  const blockNum = Number(data.block_num || 0);
  if (!uploadId || blockSize <= 0 || blockNum <= 0) {
    throw new Error(`飞书云空间分片上传初始化返回异常：${JSON.stringify(data)}`);
  }
  return {
    uploadId,
    blockSize,
    blockNum,
  };
}

async function uploadFeishuDriveFileMultipart(filePath, fileName, fileSize, token, options = {}) {
  const prepareData = await feishuJsonRequest(
    'POST',
    '/open-apis/drive/v1/files/upload_prepare',
    {
      file_name: fileName,
      parent_type: FEISHU_MINUTES_DRIVE_PARENT_TYPE || 'explorer',
      parent_node: FEISHU_MINUTES_DRIVE_FOLDER_TOKEN || '',
      size: fileSize,
    },
    token,
    '飞书云空间分片上传初始化',
    options
  );
  const session = parseFeishuUploadSession(prepareData);
  console.log(`飞书云空间分片上传：${session.blockNum} 片，每片 ${session.blockSize} bytes`);

  for (let seq = 0; seq < session.blockNum; seq += 1) {
    const offset = seq * session.blockSize;
    const partSize = Math.min(session.blockSize, fileSize - offset);
    const form = new FormData();
    form.append('upload_id', session.uploadId);
    form.append('seq', String(seq));
    form.append('size', String(partSize));
    form.append('file', createReadStream(filePath, { start: offset, end: offset + partSize - 1 }), {
      filename: fileName,
      contentType: contentTypeFor(filePath),
      knownLength: partSize,
    });
    await feishuMultipartRequest(
      '/open-apis/drive/v1/files/upload_part',
      form,
      token,
      `飞书云空间上传分片 ${seq + 1}/${session.blockNum}`,
      options
    );
    console.log(`飞书云空间上传分片完成：${seq + 1}/${session.blockNum}`);
  }

  const finishData = await feishuJsonRequest(
    'POST',
    '/open-apis/drive/v1/files/upload_finish',
    {
      upload_id: session.uploadId,
      block_num: session.blockNum,
    },
    token,
    '飞书云空间分片上传完成',
    options
  );
  const fileToken = finishData.file_token;
  if (!fileToken) {
    throw new Error(`飞书云空间分片上传完成但没有返回 file_token：${JSON.stringify(finishData)}`);
  }
  return {
    file_token: fileToken,
    version: finishData.version || finishData.data_version || '',
  };
}

async function uploadFeishuDriveFile(filePath, token, options = {}) {
  const fileName = path.basename(filePath);
  const fileStat = await stat(filePath);
  const maxBytes = parseInteger(FEISHU_MINUTES_UPLOAD_MAX_BYTES, 6 * 1024 * 1024 * 1024);
  if (maxBytes > 0 && fileStat.size > maxBytes) {
    throw new Error(`FEISHU_MINUTES_FILE_TOO_LARGE:${fileStat.size}:${maxBytes}`);
  }

  if (fileStat.size <= FEISHU_DRIVE_SINGLE_UPLOAD_LIMIT_BYTES) {
    return uploadFeishuDriveFileAll(filePath, fileName, fileStat.size, token, options);
  }
  return uploadFeishuDriveFileMultipart(filePath, fileName, fileStat.size, token, options);
}

function feishuMinutesWebBaseUrl() {
  return String(FEISHU_MINUTES_WEB_BASE_URL || 'https://meetings.feishu.cn').replace(/\/+$/, '');
}

function feishuMinutesSpaceBaseUrl() {
  return String(FEISHU_MINUTES_SPACE_BASE_URL || 'https://internal-api-space.feishu.cn').replace(/\/+$/, '');
}

function requireFeishuMinutesWebCookie() {
  const cookie = String(FEISHU_MINUTES_WEB_COOKIE || '').trim();
  if (!cookie) throw new Error('FEISHU_MINUTES_WEB_COOKIE_MISSING');

  const csrf = cookie.match(/(?:^|;\s*)bv_csrf_token=([^;]+)/)?.[1];
  if (!csrf) throw new Error('FEISHU_MINUTES_WEB_COOKIE_MISSING_BV_CSRF_TOKEN');
  return {
    cookie,
    csrf,
  };
}

function feishuMinutesWebHeaders() {
  const { cookie, csrf } = requireFeishuMinutesWebCookie();
  return {
    'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
    cookie,
    'bv-csrf-token': csrf,
    referer: `${feishuMinutesWebBaseUrl()}/minutes/home`,
  };
}

async function feishuMinutesWebJsonRequest(method, url, data, label, options = {}) {
  let resp;
  try {
    resp = await axios.request({
      method,
      url,
      data,
      headers: {
        ...feishuMinutesWebHeaders(),
        ...(data ? { 'content-type': 'application/json;charset=utf-8' } : {}),
      },
      maxBodyLength: Infinity,
      maxContentLength: Infinity,
      signal: options.signal,
      validateStatus: () => true,
    });
  } catch (error) {
    if (options.signal?.aborted && typeof options.createAbortError === 'function') {
      throw options.createAbortError();
    }
    throw error;
  }

  if (resp.status < 200 || resp.status >= 300) {
    throw new Error(`${label} 失败：HTTP ${resp.status} ${JSON.stringify(resp.data).slice(0, 500)}`);
  }
  if (!resp.data || Number(resp.data.code || 0) !== 0) {
    throw new Error(`${label} 失败：${JSON.stringify(resp.data).slice(0, 500)}`);
  }
  return resp.data.data || {};
}

function adler32(buffer) {
  let a = 1;
  let b = 0;
  const mod = 65521;
  for (const byte of buffer) {
    a = (a + byte) % mod;
    b = (b + a) % mod;
  }
  return ((b << 16) | a) >>> 0;
}

async function readFileHeaderBase64(filePath) {
  const handle = await open(filePath, 'r');
  try {
    const buffer = Buffer.alloc(512);
    const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0);
    return buffer.subarray(0, bytesRead).toString('base64');
  } finally {
    await handle.close();
  }
}

async function getFeishuMinutesWebQuota(fileSize, options = {}) {
  const fileInfo = `${randomUUID()}_${fileSize}`;
  const url = new URL(`${feishuMinutesWebBaseUrl()}/minutes/api/quota`);
  url.searchParams.append('file_info[]', fileInfo);
  url.searchParams.set('language', 'zh_cn');
  const data = await feishuMinutesWebJsonRequest('GET', url.href, null, '飞书妙记网页上传额度检查', options);
  if (data.has_quota === false) {
    throw new Error('FEISHU_MINUTES_WEB_QUOTA_EXCEEDED');
  }
  const uploadToken = data.upload_token?.[fileInfo];
  if (!uploadToken) {
    throw new Error(`飞书妙记网页上传额度检查成功但没有 upload_token：${JSON.stringify(data)}`);
  }
  return uploadToken;
}

async function prepareFeishuMinutesWebUpload(filePath, fileSize, uploadToken, options = {}) {
  const name = path.parse(filePath).name;
  const fileHeader = await readFileHeaderBase64(filePath);
  const data = await feishuMinutesWebJsonRequest(
    'POST',
    `${feishuMinutesWebBaseUrl()}/minutes/api/upload/prepare`,
    {
      name,
      file_size: fileSize,
      file_header: fileHeader,
      drive_upload: true,
      upload_token: uploadToken,
    },
    '飞书妙记网页上传初始化',
    options
  );

  const uploadId = data.upload_id;
  const objectToken = data.object_token;
  const vhid = data.vhid;
  if (!uploadId || !objectToken || !vhid) {
    throw new Error(`飞书妙记网页上传初始化返回异常：${JSON.stringify(data)}`);
  }
  return {
    uploadId,
    objectToken,
    vhid,
  };
}

async function uploadFeishuMinutesWebBlocks(filePath, fileSize, uploadId, options = {}) {
  const blockSize = parseInteger(FEISHU_MINUTES_WEB_UPLOAD_BLOCK_BYTES, 4 * 1024 * 1024);
  const blockNum = Math.ceil(fileSize / blockSize);
  const handle = await open(filePath, 'r');
  try {
    for (let seq = 0; seq < blockNum; seq += 1) {
      if (typeof options.beforeBlock === 'function') options.beforeBlock(seq + 1, blockNum);
      const offset = seq * blockSize;
      const size = Math.min(blockSize, fileSize - offset);
      const buffer = Buffer.alloc(size);
      const { bytesRead } = await handle.read(buffer, 0, size, offset);
      const body = bytesRead === size ? buffer : buffer.subarray(0, bytesRead);
      const checksum = adler32(body);
      const url = new URL(`${feishuMinutesSpaceBaseUrl()}/space/api/box/stream/upload/block`);
      url.searchParams.set('upload_id', uploadId);
      url.searchParams.set('seq', String(seq));
      url.searchParams.set('size', String(body.length));
      url.searchParams.set('checksum', String(checksum));

      let resp;
      try {
        resp = await axios.post(url.href, body, {
          headers: {
            ...feishuMinutesWebHeaders(),
            'content-type': 'application/octet-stream',
          },
          maxBodyLength: Infinity,
          maxContentLength: Infinity,
          signal: options.signal,
          validateStatus: () => true,
        });
      } catch (error) {
        if (options.signal?.aborted && typeof options.createAbortError === 'function') {
          throw options.createAbortError();
        }
        throw error;
      }
      if (resp.status < 200 || resp.status >= 300 || (resp.data && Number(resp.data.code || 0) !== 0)) {
        throw new Error(`飞书妙记网页上传分片 ${seq + 1}/${blockNum} 失败：HTTP ${resp.status} ${JSON.stringify(resp.data).slice(0, 500)}`);
      }
      console.log(`飞书妙记网页上传分片完成：${seq + 1}/${blockNum}`);
    }
  } finally {
    await handle.close();
  }
  return blockNum;
}

async function finishFeishuMinutesWebUpload(session, uploadToken, blockNum, options = {}) {
  const finishSpace = await feishuMinutesWebJsonRequest(
    'POST',
    `${feishuMinutesSpaceBaseUrl()}/space/api/box/upload/finish/`,
    {
      upload_id: session.uploadId,
      num_blocks: blockNum,
      vhid: session.vhid,
      risk_detection_extra: JSON.stringify({
        source_terminal: 1,
        file_operate_usage: 3,
        locale: 'zh_cn',
      }),
    },
    '飞书妙记网页上传空间完成',
    options
  );
  const finishMinutes = await feishuMinutesWebJsonRequest(
    'POST',
    `${feishuMinutesWebBaseUrl()}/minutes/api/upload/finish`,
    {
      auto_transcribe: true,
      language: FEISHU_MINUTES_WEB_UPLOAD_LANGUAGE || 'mixed',
      num_blocks: blockNum,
      upload_id: session.uploadId,
      vhid: session.vhid,
      upload_token: uploadToken,
      object_token: session.objectToken,
    },
    '飞书妙记网页上传完成',
    options
  );

  return {
    finish_space: finishSpace,
    finish_minutes: finishMinutes,
  };
}

async function uploadFeishuMinutesWebFile(filePath, outputDir, options = {}) {
  const fileStat = await stat(filePath);
  const uploadToken = await getFeishuMinutesWebQuota(fileStat.size, options);
  const session = await prepareFeishuMinutesWebUpload(filePath, fileStat.size, uploadToken, options);
  console.log(`飞书妙记网页上传初始化完成：${session.objectToken}`);
  const blockNum = await uploadFeishuMinutesWebBlocks(filePath, fileStat.size, session.uploadId, options);
  const finish = await finishFeishuMinutesWebUpload(session, uploadToken, blockNum, options);

  const result = {
    source: 'feishu_minutes_web_upload',
    file_path: filePath,
    file_size: fileStat.size,
    block_num: blockNum,
    upload_id: session.uploadId,
    vhid: session.vhid,
    object_token: session.objectToken,
    minute_token: session.objectToken,
    minute_url: `${feishuMinutesWebBaseUrl()}/minutes/${session.objectToken}`,
    ...finish,
  };
  await writeFile(path.join(outputDir, 'feishu_minutes_web_upload.json'), JSON.stringify(result, null, 2), 'utf8');
  return result;
}

function extractFeishuMinuteToken(minuteUrl) {
  try {
    const url = new URL(minuteUrl);
    const parts = url.pathname.split('/').filter(Boolean);
    const index = parts.indexOf('minutes');
    if (index >= 0 && parts[index + 1]) return parts[index + 1];
    return parts.at(-1) || '';
  } catch {
    return '';
  }
}

function collectDeepStrings(value, output = []) {
  if (value === null || value === undefined) return output;
  if (typeof value === 'string') {
    output.push(value);
    const parsed = parseJson(value, null);
    if (parsed && typeof parsed === 'object') collectDeepStrings(parsed, output);
    return output;
  }
  if (Array.isArray(value)) {
    for (const item of value) collectDeepStrings(item, output);
    return output;
  }
  if (typeof value === 'object') {
    for (const item of Object.values(value)) collectDeepStrings(item, output);
  }
  return output;
}

function safeDecodeURIComponent(value) {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function extractFeishuMinuteShare(message) {
  const content = parseJson(message?.content, {});
  const rawValues = [
    message?.content || '',
    ...collectDeepStrings(content),
  ];
  const rawText = [
    ...rawValues,
    ...rawValues.map((value) => safeDecodeURIComponent(String(value))),
  ].join('\n');

  const urlMatch = rawText.match(/https?:\/\/[^\s"'<>]*\/minutes\/([A-Za-z0-9_-]{8,})/i);
  if (urlMatch) {
    return {
      minuteToken: urlMatch[1],
      minuteUrl: urlMatch[0],
      title: extractTitleFromMessageContent(content),
    };
  }

  const tokenMatch = rawText.match(/"(?:minute_token|minutes_token|minuteToken|object_token|objectToken|token)"\s*:\s*"([A-Za-z0-9_-]{8,})"/i);
  if (tokenMatch && /妙记|minutes|recording|录音/i.test(rawText)) {
    return {
      minuteToken: tokenMatch[1],
      minuteUrl: `${feishuMinutesWebBaseUrl()}/minutes/${tokenMatch[1]}`,
      title: extractTitleFromMessageContent(content),
    };
  }

  return null;
}

function extractFeishuTranscriptDocument(message) {
  const content = parseJson(message?.content, {});
  const rawValues = [
    message?.content || '',
    ...collectDeepStrings(content),
  ];
  const rawText = [
    ...rawValues,
    ...rawValues.map((value) => safeDecodeURIComponent(String(value))),
  ].join('\n');

  const docxMatch = rawText.match(/https?:\/\/[^\s"'<>]*\/docx\/([A-Za-z0-9_-]{8,})/i);
  if (!docxMatch) return null;

  const title = extractTitleFromMessageContent(content, '文字记录') || '文字记录';
  const transcriptLike = /文字记录|录音主题|录音时间|说话人|智能纪要|妙记|会议纪要/i.test(`${title}\n${rawText}`);
  return {
    documentId: docxMatch[1],
    documentUrl: docxMatch[0],
    title,
    transcriptLike,
  };
}

function processableMessageKind(message) {
  if (getAttachment(message)) return 'audio';
  if (extractFeishuMinuteShare(message)) return 'feishu_minutes_share';
  if (extractFeishuTranscriptDocument(message)) return 'transcript_document';
  return null;
}

function extractTitleFromMessageContent(content, fallback = '飞书妙记') {
  const candidates = [];
  const walk = (value, key = '') => {
    if (value === null || value === undefined) return;
    if (typeof value === 'string') {
      const text = value.trim();
      if (text && text.length <= 80 && /title|name|text|summary|subject/i.test(key)) {
        candidates.push(text);
      }
      return;
    }
    if (Array.isArray(value)) {
      for (const item of value) walk(item, key);
      return;
    }
    if (typeof value === 'object') {
      for (const [childKey, childValue] of Object.entries(value)) walk(childValue, childKey);
    }
  };
  walk(content);

  return candidates.find((text) => !/^https?:\/\//i.test(text) && !/^你可编辑$/.test(text)) || fallback;
}

async function uploadFeishuMinute(fileToken, token, options = {}) {
  const data = await feishuJsonRequest(
    'POST',
    '/open-apis/minutes/v1/minutes/upload',
    { file_token: fileToken },
    token,
    '飞书妙记生成',
    options
  );
  const minuteUrl = data.minute_url || '';
  const minuteToken = extractFeishuMinuteToken(minuteUrl);
  if (!minuteUrl || !minuteToken) {
    throw new Error(`飞书妙记生成成功但没有返回可用 minute_url：${JSON.stringify(data)}`);
  }
  return {
    minute_url: minuteUrl,
    minute_token: minuteToken,
  };
}

function parseTranscriptTimestamp(raw) {
  const parts = String(raw || '').split(':').map((part) => Number(part));
  if (parts.some((part) => !Number.isFinite(part))) return 0;
  if (parts.length === 3) return parts[0] * 3600 + parts[1] * 60 + parts[2];
  if (parts.length === 2) return parts[0] * 60 + parts[1];
  return 0;
}

function normalizeFeishuSpeakerName(raw) {
  const text = String(raw || '').trim();
  const speakerMatch = text.match(/^(?:speaker|说话人)\s*(\d+)$/i);
  if (speakerMatch) return `说话人 ${speakerMatch[1]}`;
  return normalizeSpeakerName(text || '说话人 1');
}

function parseFeishuTranscriptSegments(transcript) {
  const segments = [];
  let current = null;
  const pushCurrent = () => {
    if (current?.text?.trim()) {
      segments.push({
        ...current,
        text: current.text.trim(),
      });
    }
  };

  for (const rawLine of String(transcript || '').split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) {
      pushCurrent();
      current = null;
      continue;
    }

    const withTime = line.match(/^(.{1,30}?)\s+(\d{1,2}:\d{2}(?::\d{2})?)\s*[:：]?\s*(.*)$/);
    const withColon = line.match(/^((?:speaker|说话人)\s*\d+|[^:：]{1,20})[:：]\s*(.+)$/i);
    if (withTime) {
      pushCurrent();
      current = {
        speaker: normalizeFeishuSpeakerName(withTime[1]),
        start: parseTranscriptTimestamp(withTime[2]),
        end: parseTranscriptTimestamp(withTime[2]),
        cluster: segments.length + 1,
        text: withTime[3] || '',
      };
      continue;
    }
    if (withColon && /^(?:speaker|说话人)\s*\d+$/i.test(withColon[1].trim())) {
      pushCurrent();
      current = {
        speaker: normalizeFeishuSpeakerName(withColon[1]),
        start: 0,
        end: 0,
        cluster: segments.length + 1,
        text: withColon[2] || '',
      };
      continue;
    }

    if (current) {
      current.text = `${current.text ? `${current.text}\n` : ''}${line}`;
    }
  }

  pushCurrent();
  return segments;
}

async function fetchFeishuMinuteArtifacts(minuteToken, token, options = {}) {
  const minuteData = await feishuJsonRequest(
    'GET',
    `/open-apis/minutes/v1/minutes/${encodeURIComponent(minuteToken)}`,
    null,
    token,
    '飞书妙记详情',
    options
  );
  const artifactData = await feishuJsonRequest(
    'GET',
    `/open-apis/minutes/v1/minutes/${encodeURIComponent(minuteToken)}/artifacts`,
    null,
    token,
    '飞书妙记产物',
    options
  );
  return {
    minute: minuteData.minute || {},
    artifacts: artifactData,
  };
}

async function pollFeishuMinuteArtifacts(minuteToken, token, messageId = '', options = {}) {
  const taskContext = options.taskContext;
  const intervalMs = Math.max(5000, parseInteger(FEISHU_MINUTES_POLL_INTERVAL_MS, 5000));
  const timeoutMs = Math.max(
    intervalMs,
    timeoutForProcessingStep(FEISHU_MINUTES_POLL_TIMEOUT_MS, taskContext, 'feishu_minutes_poll')
  );
  const deadline = Date.now() + timeoutMs;
  const logPrefix = messageId ? `消息 ${messageId} ` : '';
  let lastResult = null;

  while (Date.now() < deadline) {
    throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_poll');
    try {
      lastResult = await fetchFeishuMinuteArtifacts(
        minuteToken,
        token,
        requestOptionsForProcessingTask(taskContext, 'feishu_minutes_poll')
      );
      const transcript = String(lastResult.artifacts?.transcript || '').trim();
      console.log(`${logPrefix}飞书妙记产物状态：${minuteToken} ${transcript ? 'ready' : 'processing'}`);
      if (transcript) return lastResult;
    } catch (error) {
      if (!isFeishuMinutesProcessingError(error)) throw error;
      console.log(`${logPrefix}飞书妙记仍在生成：${minuteToken}`);
    }
    const sleepMs = taskContext?.timeoutMs
      ? Math.min(intervalMs, Math.max(1000, remainingProcessingMs(taskContext, intervalMs)))
      : intervalMs;
    await sleep(sleepMs);
  }

  throw new Error(`飞书妙记生成超时：${minuteToken}${lastResult ? `，最后结果：${JSON.stringify(lastResult)}` : ''}`);
}

async function transcribeAudioFeishuMinutes(filePath, messageId, options = {}) {
  requireFeishuMinutesConfig();
  const taskContext = options.taskContext;
  const outputDir = path.join(transcriptsDir, messageId);
  await mkdir(outputDir, { recursive: true });

  throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_prepare');
  const token = await getFeishuMinutesUserAccessToken();
  const fileStat = await stat(filePath);
  let driveUpload = null;
  let minuteUpload = null;
  const useWebUpload = parseBoolean(FEISHU_MINUTES_WEB_UPLOAD_ENABLED, true)
    && fileStat.size > FEISHU_DRIVE_SINGLE_UPLOAD_LIMIT_BYTES;
  const requestOptions = {
    ...requestOptionsForProcessingTask(taskContext, 'feishu_minutes_upload'),
    beforeBlock: () => throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_upload'),
  };

  if (useWebUpload) {
    minuteUpload = await uploadFeishuMinutesWebFile(filePath, outputDir, requestOptions);
    console.log(`消息 ${messageId} 飞书妙记网页端原文件上传完成：${minuteUpload.minute_url}`);
  } else {
    try {
      driveUpload = await uploadFeishuDriveFile(filePath, token, requestOptions);
    } catch (error) {
      if (Number(error?.feishuCode) !== 1061043 || !parseBoolean(FEISHU_MINUTES_WEB_UPLOAD_ENABLED, true)) {
        throw error;
      }
      console.warn('飞书云空间提示文件过大，改用飞书妙记网页端原文件上传链路。');
      minuteUpload = await uploadFeishuMinutesWebFile(filePath, outputDir, requestOptions);
    }

    if (driveUpload) {
      await writeFile(path.join(outputDir, 'feishu_drive_upload.json'), JSON.stringify(driveUpload, null, 2), 'utf8');
      console.log(`消息 ${messageId} 已上传到飞书云空间：${driveUpload.file_token}`);
      throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_create');
      minuteUpload = await uploadFeishuMinute(driveUpload.file_token, token, requestOptions);
    }
  }
  await writeFile(path.join(outputDir, 'feishu_minutes_upload.json'), JSON.stringify(minuteUpload, null, 2), 'utf8');
  console.log(`消息 ${messageId} 飞书妙记已创建：${minuteUpload.minute_url}`);

  const detail = await pollFeishuMinuteArtifacts(minuteUpload.minute_token, token, messageId, { taskContext });
  await writeFile(path.join(outputDir, 'feishu_minutes_artifacts.json'), JSON.stringify(detail, null, 2), 'utf8');

  const transcriptText = String(detail.artifacts?.transcript || '').trim();
  const segments = parseFeishuTranscriptSegments(transcriptText);
  const rawPayload = {
    created_at: new Date().toISOString(),
    engine: 'feishu minutes',
    input_file: filePath,
    drive_upload: driveUpload,
    minute_upload: minuteUpload,
    minute: detail.minute,
    artifacts: detail.artifacts,
    segments,
    raw_asr: {
      duration: segments.length ? Math.max(...segments.map((segment) => Number(segment.end) || 0)) : 0,
      transcript: transcriptText,
    },
  };
  const rawJsonPath = path.join(outputDir, 'transcript_raw.json');
  await writeFile(rawJsonPath, JSON.stringify(rawPayload, null, 2), 'utf8');
  await writeFile(path.join(outputDir, 'transcript.txt'), `${transcriptText}\n`, 'utf8');

  return {
    text: `${transcriptText}\n`,
    outputDir,
    rawJsonPath,
  };
}

async function transcribeFeishuMinuteShare(minuteShare, messageId, options = {}) {
  requireFeishuMinutesConfig();
  const taskContext = options.taskContext;
  const outputDir = path.join(transcriptsDir, messageId);
  await mkdir(outputDir, { recursive: true });

  const token = await getFeishuMinutesUserAccessToken();
  const minuteUpload = {
    source: 'feishu_minutes_share',
    minute_url: minuteShare.minuteUrl,
    minute_token: minuteShare.minuteToken,
  };
  await writeFile(path.join(outputDir, 'feishu_minutes_share.json'), JSON.stringify(minuteUpload, null, 2), 'utf8');
  console.log(`消息 ${messageId} 检测到飞书妙记分享：${minuteShare.minuteToken}`);

  throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_share_poll');
  const detail = await pollFeishuMinuteArtifacts(minuteShare.minuteToken, token, messageId, { taskContext });
  await writeFile(path.join(outputDir, 'feishu_minutes_artifacts.json'), JSON.stringify(detail, null, 2), 'utf8');

  const transcriptText = String(detail.artifacts?.transcript || '').trim();
  const segments = parseFeishuTranscriptSegments(transcriptText);
  const title = detail.minute?.topic || detail.minute?.title || detail.minute?.name || minuteShare.title || '飞书妙记';
  const rawPayload = {
    created_at: new Date().toISOString(),
    engine: 'feishu minutes share',
    input_minute_url: minuteShare.minuteUrl,
    minute_upload: minuteUpload,
    minute: detail.minute,
    artifacts: detail.artifacts,
    segments,
    raw_asr: {
      duration: segments.length ? Math.max(...segments.map((segment) => Number(segment.end) || 0)) : 0,
      transcript: transcriptText,
    },
  };
  const rawJsonPath = path.join(outputDir, 'transcript_raw.json');
  await writeFile(rawJsonPath, JSON.stringify(rawPayload, null, 2), 'utf8');

  return {
    text: `${transcriptText}\n`,
    outputDir,
    rawJsonPath,
    title,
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

async function pollVolcengineTask(taskId, messageId = '', options = {}) {
  const taskContext = options.taskContext;
  const intervalMs = Math.max(30000, parseInteger(VOLCENGINE_LARK_MINUTES_POLL_INTERVAL_MS, 30000));
  const timeoutMs = Math.max(
    intervalMs,
    timeoutForProcessingStep(VOLCENGINE_LARK_MINUTES_POLL_TIMEOUT_MS, taskContext, 'volcengine_poll')
  );
  const deadline = Date.now() + timeoutMs;
  const logPrefix = messageId ? `消息 ${messageId} ` : '';

  while (Date.now() < deadline) {
    throwIfProcessingTaskExpired(taskContext, 'volcengine_poll');
    const json = await queryVolcengineTask(taskId);
    const data = json?.Data || {};
    const status = data.Status;
    console.log(`${logPrefix}豆包语音妙记任务状态：${taskId} ${status || 'unknown'}`);

    if (status === 'success') return data;
    if (status === 'failed') {
      throw new Error(`豆包语音妙记任务失败：${data.ErrCode || '-'} ${data.ErrMessage || ''}`);
    }

    const sleepMs = taskContext?.timeoutMs
      ? Math.min(intervalMs, Math.max(1000, remainingProcessingMs(taskContext, intervalMs)))
      : intervalMs;
    await sleep(sleepMs);
  }

  throw new Error(`豆包语音妙记任务超时：${taskId}`);
}

async function fetchVolcengineJsonFile(url, options = {}) {
  const taskContext = options.taskContext;
  throwIfProcessingTaskExpired(taskContext, 'volcengine_fetch_result');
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

async function applyLocalDiarizationFallback(filePath, messageId, segments, options = {}) {
  const taskContext = options.taskContext;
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
  throwIfProcessingTaskExpired(taskContext, 'volcengine_local_diarization');
  await runLocalTranscriber(filePath, outputDir, workDir, {
    maxSpeakers: parseInteger(VOLCENGINE_LARK_MINUTES_LOCAL_DIARIZATION_MAX_SPEAKERS, 6),
    taskContext,
  });
  throwIfProcessingTaskExpired(taskContext, 'volcengine_local_diarization');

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

async function transcribeAudioVolcengine(filePath, messageId, options = {}) {
  requireVolcengineConfig();
  const taskContext = options.taskContext;
  const outputDir = path.join(transcriptsDir, messageId);
  await mkdir(outputDir, { recursive: true });

  throwIfProcessingTaskExpired(taskContext, 'volcengine_prepare');
  const prepared = await prepareVolcengineMediaFile(filePath);
  const speakerCount = resolveVolcengineSpeakerCount(filePath);
  let fileRef = null;

  try {
    fileRef = await createVolcengineInputFileUrl(prepared.filePath, messageId);
    console.log(`消息 ${messageId} 提交豆包语音妙记音频 URL 来源：${fileRef.kind}`);
    console.log(
      `消息 ${messageId} 豆包语音妙记说话人数：${formatSpeakerCountForLog(speakerCount.count)} (${speakerCount.source})`
    );
    throwIfProcessingTaskExpired(taskContext, 'volcengine_submit');
    const taskId = await submitVolcengineTask(fileRef.url, prepared.fileType, speakerCount.count);
    console.log(`消息 ${messageId} 豆包语音妙记 TaskID：${taskId}`);

    const taskData = await pollVolcengineTask(taskId, messageId, { taskContext });
    const resultUrl = taskData?.Result?.AudioTranscriptionFile;
    if (!resultUrl) {
      throw new Error(`豆包语音妙记任务成功但没有 AudioTranscriptionFile：${JSON.stringify(taskData)}`);
    }

    const sentences = await fetchVolcengineJsonFile(resultUrl, { taskContext });
    const sentenceList = Array.isArray(sentences) ? sentences : [];
    let segments = sentenceList.map(volcengineSentenceToSegment).filter((segment) => segment.text);
    const localDiarizationFallback = await applyLocalDiarizationFallback(filePath, messageId, segments, { taskContext });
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

async function transcribeAudio(filePath, messageId, options = {}) {
  if (TRANSCRIBE_PROVIDER === 'openai') {
    return transcribeAudioOpenAI(filePath, options);
  }
  if (isFeishuMinutesProvider()) {
    return transcribeAudioFeishuMinutes(filePath, messageId, options);
  }
  if (isVolcengineProvider()) {
    return transcribeAudioVolcengine(filePath, messageId, options);
  }

  return transcribeAudioLocal(filePath, messageId, options);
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

function rawMaterialUploadAudio() {
  return parseBoolean(RAW_MATERIAL_UPLOAD_AUDIO, false);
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

function buildRawMaterialCommitMessage(date, senderName, originalStem, includesAudio = rawMaterialUploadAudio()) {
  const material = includesAudio ? '录音和逐字稿' : '逐字稿';
  return `添加 ${formatCompactDate(date)} ${senderName} ${originalStem} ${material}`;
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

async function archiveRawMaterial(audioPath, transcriptPath, date, senderName, originalStem, options = {}) {
  if (!rawMaterialSyncEnabled()) return null;

  const repoStat = await stat(RAW_MATERIAL_REPO_DIR);
  if (!repoStat.isDirectory()) {
    throw new Error(`RAW_MATERIAL_REPO_NOT_DIRECTORY:${RAW_MATERIAL_REPO_DIR}`);
  }

  const includeAudio = rawMaterialUploadAudio() && Boolean(audioPath);
  if (includeAudio) {
    await assertRawMaterialFileSize(audioPath);
  }
  await assertRawMaterialFileSize(transcriptPath);

  const targetDir = rawMaterialDailyDir(date);
  await mkdir(targetDir, { recursive: true });
  const copiedTranscriptPath = await copyRawMaterialFile(transcriptPath, targetDir);
  const copiedPaths = [copiedTranscriptPath];
  let copiedAudioPath = null;
  if (includeAudio) {
    copiedAudioPath = await copyRawMaterialFile(audioPath, targetDir);
    copiedPaths.unshift(copiedAudioPath);
  }
  console.log(`已复制${includeAudio ? '录音和' : ''}逐字稿到 ${targetDir}`);

  if (options.sync === false) {
    return {
      targetDir,
      copiedAudioPath,
      copiedTranscriptPath,
      copiedPaths,
      syncSkipped: true,
    };
  }

  const gitResult = await syncRawMaterialToGithub(
    copiedPaths,
    date,
    senderName,
    originalStem
  );

  return {
    targetDir,
    copiedAudioPath,
    copiedTranscriptPath,
    copiedPaths,
    ...gitResult,
  };
}

function serviceAnalysisEnabled() {
  return parseBoolean(AI_ANALYSIS_ENABLED, true);
}

function experimentsDailyDir(date) {
  return path.join(
    SERVICE_ANALYSIS_EXPERIMENTS_DIR,
    `${formatCompactDate(date)}${SERVICE_ANALYSIS_DAILY_DIR_SUFFIX}`
  );
}

function bl71RelativePath(filePath) {
  return path.relative(BL71_REPO_DIR, filePath).replace(/\\/g, '/');
}

function knowledgeBaseDir() {
  return path.join(BL71_REPO_DIR, 'knowledge_base');
}

function beauticianProfilesDir() {
  return path.join(knowledgeBaseDir(), '美容师画像');
}

function customerProfilesDir() {
  return path.join(knowledgeBaseDir(), '客户画像');
}

function profileUpdateEnabled() {
  return parseBoolean(PROFILE_UPDATE_ENABLED, true) && serviceAnalysisEnabled();
}

function xiaomianAoEnabled() {
  return parseBoolean(XIAOMIAN_AO_ENABLED, true);
}

async function readFileIfExists(filePath, encoding = 'utf8') {
  try {
    return await readFile(filePath, encoding);
  } catch (error) {
    if (error?.code === 'ENOENT') return '';
    throw error;
  }
}

function truncateText(text, maxChars) {
  const raw = String(text || '');
  const max = Math.max(0, parseInteger(maxChars, 0));
  if (!max || raw.length <= max) return raw;
  const headLength = Math.floor(max * 0.65);
  const tailLength = Math.max(0, max - headLength - 80);
  return [
    raw.slice(0, headLength),
    '',
    `... 内容过长，已截断 ${raw.length - headLength - tailLength} 字 ...`,
    '',
    raw.slice(raw.length - tailLength),
  ].join('\n');
}

function stripHtmlToText(html) {
  return String(html || '')
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<br\s*\/?>/gi, '\n')
    .replace(/<\/(p|div|section|article|h[1-6]|li|tr)>/gi, '\n')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&nbsp;/g, ' ')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/\n{3,}/g, '\n\n')
    .replace(/[ \t]{2,}/g, ' ')
    .trim();
}

function extractJsonFromAiOutput(output, label = 'AI 输出') {
  const text = String(output || '').trim();
  if (!text) throw new Error(`${label} 为空。`);

  const fenced = text.match(/```(?:json)?\s*([\s\S]*?)```/i);
  const candidate = fenced?.[1]?.trim() || text;
  try {
    return JSON.parse(candidate);
  } catch {
    const start = candidate.indexOf('{');
    const end = candidate.lastIndexOf('}');
    if (start >= 0 && end > start) {
      return JSON.parse(candidate.slice(start, end + 1));
    }
    throw new Error(`${label} 不是可解析 JSON：${text.slice(0, 300)}`);
  }
}

function normalizeEntityName(raw, fallback = '') {
  return String(raw || fallback)
    .replace(/[\\/:"*?<>|]+/g, '_')
    .replace(/\s+/g, '')
    .replace(/^#+/, '')
    .trim()
    .slice(0, 40);
}

function profilePathFor(dir, name) {
  const safeName = normalizeEntityName(name, '未命名');
  return path.join(dir, `${safeName}.md`);
}

async function listFilesRecursive(dir, extensions = new Set(['.md', '.txt', '.html'])) {
  const output = [];
  let entries = [];
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch (error) {
    if (error?.code === 'ENOENT') return output;
    throw error;
  }

  for (const entry of entries) {
    if (entry.name === '.git' || entry.name === 'node_modules') continue;
    const filePath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      output.push(...await listFilesRecursive(filePath, extensions));
    } else if (entry.isFile() && extensions.has(path.extname(entry.name).toLowerCase())) {
      output.push(filePath);
    }
  }
  return output;
}

async function readProfileFiles(dir, maxCharsPerFile = 12000) {
  const files = await listFilesRecursive(dir, new Set(['.md']));
  const profiles = [];
  for (const filePath of files.sort()) {
    if (path.basename(filePath) === '.gitkeep') continue;
    const text = await readFileIfExists(filePath, 'utf8');
    if (!text.trim()) continue;
    profiles.push({
      path: filePath,
      relativePath: bl71RelativePath(filePath),
      text: truncateText(text, maxCharsPerFile),
    });
  }
  return profiles;
}

function formatProfileContext(title, profiles) {
  if (!profiles.length) return `${title}：暂无已有画像。`;
  return [
    `${title}：`,
    ...profiles.map((profile) => [
      '',
      `--- ${profile.relativePath} ---`,
      profile.text,
    ].join('\n')),
  ].join('\n');
}

function buildServiceAnalysisFileBase(date, senderName, originalStem) {
  return safeNamePart(
    `${formatFileTimestamp(date)}-${senderName}-${originalStem}-美容师服务分析报告`,
    '美容师服务分析报告'
  );
}

function buildServiceAnalysisPrompt(promptText, transcriptText, meta) {
  return [
    '请严格根据下面的「分析 Prompt」和「逐字稿」生成完整 HTML 报告。',
    '',
    '输出要求：',
    '- 只输出 HTML 源码。',
    '- 不要输出 Markdown 代码围栏。',
    '- 不要输出解释、前言或后记。',
    '- HTML 需要可直接保存为 .html 并在浏览器打开。',
    '',
    '报告元信息：',
    `- 发送人：${meta.senderName}`,
    `- 录音文件：${meta.originalStem}`,
    `- 录音时间：${formatChineseDateTime(meta.date)}`,
    '',
    '--- 分析 Prompt ---',
    promptText,
    '',
    '--- 逐字稿 ---',
    transcriptText,
  ].join('\n');
}

function serviceAnalysisProvider() {
  return String(SERVICE_ANALYSIS_PROVIDER || 'codex').trim().toLowerCase();
}

function extractHtmlFromAnalysisOutput(output, providerName = 'AI') {
  const text = String(output || '').trim();
  const fenced = text.match(/```(?:html)?\s*([\s\S]*?)```/i);
  if (fenced?.[1]) return fenced[1].trim();

  const htmlStart = text.search(/<!doctype\s+html|<html[\s>]/i);
  const htmlEnd = text.toLowerCase().lastIndexOf('</html>');
  if (htmlStart >= 0 && htmlEnd >= htmlStart) {
    return text.slice(htmlStart, htmlEnd + '</html>'.length).trim();
  }

  if (/<body[\s>]|<section[\s>]|<div[\s>]/i.test(text)) {
    return text;
  }

  throw new Error(`${providerName} 没有输出可识别的 HTML：${text.slice(0, 300)}`);
}

async function buildServiceAnalysisInput(transcriptPath, outputDir, date, senderName, originalStem, filePrefix) {
  const promptText = await readFile(SERVICE_ANALYSIS_PROMPT_PATH, 'utf8');
  const transcriptText = await readFile(transcriptPath, 'utf8');
  const input = buildServiceAnalysisPrompt(promptText, transcriptText, {
    date,
    senderName,
    originalStem,
  });
  await writeFile(path.join(outputDir, `${filePrefix}_service_analysis_prompt.txt`), input, 'utf8');
  return input;
}

function appendCodexConfigArg(args, key, value) {
  if (!value) return;
  args.push('-c', `${key}=${JSON.stringify(String(value))}`);
}

async function runCodexTextTask(input, outputDir, filePrefix, label, options = {}) {
  await mkdir(outputDir, { recursive: true });
  const inputPath = path.join(outputDir, `${filePrefix}_prompt.txt`);
  const outputPath = path.join(outputDir, `${filePrefix}_output.txt`);
  await writeFile(inputPath, input, 'utf8');

  const args = [
    'exec',
    '--ephemeral',
    '--ignore-rules',
    '--sandbox',
    options.sandbox || 'read-only',
    '--color',
    'never',
    '--cd',
    BL71_REPO_DIR,
    '--output-last-message',
    outputPath,
  ];
  if (options.model || CODEX_MODEL) {
    args.push('--model', options.model || CODEX_MODEL);
  }
  appendCodexConfigArg(args, 'model_reasoning_effort', options.reasoningEffort || CODEX_REASONING_EFFORT);
  appendCodexConfigArg(args, 'service_tier', options.serviceTier || CODEX_SERVICE_TIER);
  args.push('-');

  const result = await runCommandWithInput(
    CODEX_CLI_PATH,
    args,
    label,
    {
      cwd: BL71_REPO_DIR,
      input,
      timeoutMs: Math.max(0, parseInteger(options.timeoutMs, CODEX_TIMEOUT_MS)),
      createTimeoutError: options.createTimeoutError,
    }
  );

  if (result.stdout.trim()) {
    await writeFile(path.join(outputDir, `${filePrefix}_stdout.txt`), result.stdout, 'utf8');
  }
  if (result.stderr.trim()) {
    await writeFile(path.join(outputDir, `${filePrefix}_stderr.txt`), result.stderr, 'utf8');
  }

  const output = await readFile(outputPath, 'utf8').catch(() => result.stdout);
  return {
    text: output,
    inputPath,
    outputPath,
  };
}

async function runCodexHtmlAnalysis(transcriptPath, outputDir, date, senderName, originalStem, options = {}) {
  const taskContext = options.taskContext;
  const input = await buildServiceAnalysisInput(
    transcriptPath,
    outputDir,
    date,
    senderName,
    originalStem,
    'codex'
  );
  const codexOutputPath = path.join(outputDir, 'codex_service_analysis_output.html');
  const args = [
    'exec',
    '--ephemeral',
    '--ignore-rules',
    '--sandbox',
    'read-only',
    '--color',
    'never',
    '--cd',
    BL71_REPO_DIR,
    '--output-last-message',
    codexOutputPath,
  ];
  if (CODEX_MODEL) {
    args.push('--model', CODEX_MODEL);
  }
  appendCodexConfigArg(args, 'model_reasoning_effort', CODEX_REASONING_EFFORT);
  appendCodexConfigArg(args, 'service_tier', CODEX_SERVICE_TIER);
  args.push('-');

  const result = await runCommandWithInput(
    CODEX_CLI_PATH,
    args,
    'codex-service-analysis',
    {
      cwd: BL71_REPO_DIR,
      input,
      timeoutMs: timeoutForProcessingStep(CODEX_TIMEOUT_MS, taskContext, 'service_analysis_codex'),
      createTimeoutError: taskContext?.timeoutMs
        ? () => createProcessingTaskTimeoutError(taskContext, 'service_analysis_codex')
        : undefined,
    }
  );
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_codex');

  if (result.stdout.trim()) {
    await writeFile(path.join(outputDir, 'codex_service_analysis_stdout.txt'), result.stdout, 'utf8');
  }
  if (result.stderr.trim()) {
    await writeFile(path.join(outputDir, 'codex_service_analysis_stderr.txt'), result.stderr, 'utf8');
  }

  const output = await readFile(codexOutputPath, 'utf8').catch(() => result.stdout);
  return extractHtmlFromAnalysisOutput(output, 'Codex');
}

async function runWorkBuddyHtmlAnalysis(transcriptPath, outputDir, date, senderName, originalStem, options = {}) {
  const taskContext = options.taskContext;
  const input = await buildServiceAnalysisInput(
    transcriptPath,
    outputDir,
    date,
    senderName,
    originalStem,
    'workbuddy'
  );
  const workbuddyOutputPath = path.join(outputDir, 'workbuddy_service_analysis_output.txt');

  const args = [
    WORKBUDDY_CLI_PATH,
    '-p',
    '--tools',
    '',
    '--max-turns',
    String(parseInteger(WORKBUDDY_MAX_TURNS, 1)),
  ];
  if (WORKBUDDY_MODEL) {
    args.push('--model', WORKBUDDY_MODEL);
  }

  const result = await runCommandWithInput(
    WORKBUDDY_NODE_PATH,
    args,
    'workbuddy-service-analysis',
    {
      cwd: BL71_REPO_DIR,
      input,
      timeoutMs: timeoutForProcessingStep(WORKBUDDY_TIMEOUT_MS, taskContext, 'service_analysis_workbuddy'),
      createTimeoutError: taskContext?.timeoutMs
        ? () => createProcessingTaskTimeoutError(taskContext, 'service_analysis_workbuddy')
        : undefined,
    }
  );
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_workbuddy');

  if (result.stderr.trim()) {
    await writeFile(path.join(outputDir, 'workbuddy_service_analysis_stderr.txt'), result.stderr, 'utf8');
  }
  await writeFile(workbuddyOutputPath, result.stdout, 'utf8');
  return extractHtmlFromAnalysisOutput(result.stdout, 'WorkBuddy');
}

async function runServiceAnalysisHtml(transcriptPath, outputDir, date, senderName, originalStem, options = {}) {
  const taskContext = options.taskContext;
  const provider = serviceAnalysisProvider();
  const startedAt = Date.now();
  console.log(`美容师服务分析开始：provider=${provider}`);
  let html;
  if (provider === 'codex') {
    html = await runCodexHtmlAnalysis(transcriptPath, outputDir, date, senderName, originalStem, { taskContext });
  } else if (provider === 'workbuddy') {
    html = await runWorkBuddyHtmlAnalysis(transcriptPath, outputDir, date, senderName, originalStem, { taskContext });
  } else {
    throw new Error(`SERVICE_ANALYSIS_PROVIDER_INVALID:${SERVICE_ANALYSIS_PROVIDER}`);
  }
  console.log(`美容师服务分析完成：provider=${provider}，耗时 ${formatDuration((Date.now() - startedAt) / 1000)}`);
  return html;
}

async function screenshotHtml(htmlPath, screenshotPath, options = {}) {
  const taskContext = options.taskContext;
  throwIfProcessingTaskExpired(taskContext, 'analysis_screenshot');
  const { chromium } = await import('playwright-core');
  const browser = await chromium.launch({
    executablePath: ANALYSIS_SCREENSHOT_CHROME_PATH,
    headless: true,
    args: ['--no-sandbox', '--disable-gpu'],
  });

  try {
    const baseWidth = parseInteger(ANALYSIS_SCREENSHOT_WIDTH, 1280);
    const baseQuality = Math.min(Math.max(parseInteger(ANALYSIS_SCREENSHOT_QUALITY, 82), 30), 95);
    const maxBytes = parseInteger(ANALYSIS_SCREENSHOT_MAX_BYTES, 10000000);
    const attempts = [
      { width: baseWidth, quality: baseQuality },
      { width: Math.min(baseWidth, 1100), quality: Math.min(baseQuality, 78) },
      { width: Math.min(baseWidth, 900), quality: 72 },
      { width: Math.min(baseWidth, 760), quality: 65 },
      { width: Math.min(baseWidth, 640), quality: 58 },
    ];

    const page = await browser.newPage();
    throwIfProcessingTaskExpired(taskContext, 'analysis_screenshot');
    await page.goto(pathToFileURL(htmlPath).href, { waitUntil: 'networkidle' });

    for (const attempt of attempts) {
      throwIfProcessingTaskExpired(taskContext, 'analysis_screenshot');
      await page.setViewportSize({ width: attempt.width, height: 1200 });
      await page.screenshot({
        path: screenshotPath,
        fullPage: true,
        type: 'jpeg',
        quality: attempt.quality,
      });
      const imageStat = await stat(screenshotPath);
      if (maxBytes <= 0 || imageStat.size <= maxBytes) {
        throwIfProcessingTaskExpired(taskContext, 'analysis_screenshot');
        return {
          width: attempt.width,
          quality: attempt.quality,
          size: imageStat.size,
        };
      }
    }

    const imageStat = await stat(screenshotPath);
    throw new Error(`ANALYSIS_SCREENSHOT_TOO_LARGE:${imageStat.size}:${maxBytes}`);
  } finally {
    await browser.close();
  }
}

async function syncExperimentsToGithub(copiedPaths, date, senderName, originalStem) {
  const relativePaths = copiedPaths.map(bl71RelativePath);
  await runGit(['add', '--', ...relativePaths], { cwd: BL71_REPO_DIR });

  const status = await runGit(['status', '--porcelain', '--', ...relativePaths], { cwd: BL71_REPO_DIR });
  if (!status.stdout.trim()) {
    return {
      committed: false,
      pushed: false,
      reason: 'no_changes',
    };
  }

  const commitMessage = `添加 ${formatCompactDate(date)} ${senderName} ${originalStem} 美容师服务分析报告`;
  await runGit(['commit', '-m', commitMessage, '--only', '--', ...relativePaths], { cwd: BL71_REPO_DIR });

  if (parseBoolean(EXPERIMENTS_GIT_PULL_REBASE, true)) {
    await runGit(['pull', '--rebase', '--autostash'], { cwd: BL71_REPO_DIR });
  }

  let pushed = false;
  if (parseBoolean(EXPERIMENTS_GIT_PUSH, true)) {
    await runGit(['push'], { cwd: BL71_REPO_DIR });
    pushed = true;
  }

  return {
    committed: true,
    pushed,
  };
}

function enqueueGithubSync(label, task) {
  const run = githubSyncQueue.then(task, task);
  githubSyncQueue = run.catch((error) => {
    console.error(`${label}失败：`, error);
  });
  return run;
}

function formatDurationMs(ms) {
  const totalSeconds = Math.max(0, Math.round(ms / 1000));
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  if (!minutes) return `${seconds}s`;
  return `${minutes}m${String(seconds).padStart(2, '0')}s`;
}

function serializableProcessingTask(task) {
  return {
    id: task.id,
    kind: task.kind,
    label: task.label,
    messageId: task.messageId,
    message: task.message,
    sender: task.sender,
    createdAt: task.createdAt,
    attempts: task.attempts || 0,
  };
}

async function persistProcessingQueue() {
  try {
    const tasks = [
      ...activeProcessingTasks.values(),
      ...processingQueue,
    ].map(serializableProcessingTask);
    await mkdir(path.dirname(processingQueueStatePath), { recursive: true });
    await writeFile(
      processingQueueStatePath,
      `${JSON.stringify({ updatedAt: new Date().toISOString(), tasks }, null, 2)}\n`,
      'utf8'
    );
  } catch (error) {
    console.error('保存录音处理队列状态失败：', error);
  }
}

async function restoreProcessingQueue() {
  try {
    const raw = await readFile(processingQueueStatePath, 'utf8');
    const state = parseJson(raw, {});
    const tasks = Array.isArray(state.tasks) ? state.tasks : [];
    for (const savedTask of tasks) {
      if (!savedTask?.message?.message_id || !savedTask.kind) continue;
      const messageId = savedTask.message.message_id;
      if (processingTaskMessageIds.has(messageId)) continue;
      const id = Number(savedTask.id) > 0 ? Number(savedTask.id) : ++processingTaskSeq;
      processingTaskSeq = Math.max(processingTaskSeq, id);
      const task = {
        id,
        kind: savedTask.kind,
        label: savedTask.label || processingKindLabel(savedTask.kind),
        messageId,
        message: savedTask.message,
        sender: savedTask.sender || null,
        createdAt: savedTask.createdAt || new Date().toISOString(),
        attempts: Number(savedTask.attempts || 0) + 1,
      };
      processingQueue.push(task);
      processingTaskMessageIds.add(messageId);
    }
    if (processingQueue.length) {
      console.log(`已从本地队列文件恢复 ${processingQueue.length} 个未完成录音处理任务。`);
      await persistProcessingQueue();
    }
  } catch (error) {
    if (error?.code !== 'ENOENT') {
      console.error('恢复录音处理队列失败：', error);
    }
  }
}

function isRecentlyCompletedProcessing(messageId) {
  if (!messageId || processingCompletedDedupWindowMs <= 0) return false;
  const completedAt = recentlyCompletedProcessing.get(messageId);
  if (!completedAt) return false;
  if (Date.now() - completedAt > processingCompletedDedupWindowMs) {
    recentlyCompletedProcessing.delete(messageId);
    return false;
  }
  return true;
}

function markProcessingCompleted(messageId) {
  if (!messageId || processingCompletedDedupWindowMs <= 0) return;
  recentlyCompletedProcessing.set(messageId, Date.now());
}

function processingKindLabel(kind) {
  if (kind === 'feishu_minutes_share') return '飞书妙记';
  if (kind === 'transcript_document') return '文字记录';
  return '录音';
}

function processingBlockReason(messageId, force = false) {
  if (force) return '';
  if (processingTaskMessageIds.has(messageId)) return 'pending';
  if (isRecentlyCompletedProcessing(messageId)) return 'recent';
  return '';
}

function createProcessingTaskContext(task, startedAt) {
  const timeoutMs = processingTaskTimeoutMs;
  const controller = new AbortController();
  const taskContext = {
    taskId: task.id,
    messageId: task.messageId,
    startedAt,
    timeoutMs,
    deadline: timeoutMs > 0 ? startedAt + timeoutMs : 0,
    signal: controller.signal,
    cancelTimer: () => {},
  };

  if (timeoutMs > 0) {
    const timer = setTimeout(() => {
      controller.abort(createProcessingTaskTimeoutError(taskContext, 'processing_task'));
    }, timeoutMs);
    taskContext.cancelTimer = () => clearTimeout(timer);
  }

  return taskContext;
}

function withProcessingTaskDeadline(promise, taskContext) {
  if (!taskContext?.timeoutMs || !taskContext.signal) return promise;

  return new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      reject(createProcessingTaskTimeoutError(taskContext, 'processing_task'));
    };

    if (taskContext.signal.aborted) {
      onAbort();
      return;
    }

    taskContext.signal.addEventListener('abort', onAbort, { once: true });
    Promise.resolve(promise).then(
      (value) => {
        if (settled) return;
        settled = true;
        taskContext.signal.removeEventListener('abort', onAbort);
        resolve(value);
      },
      (error) => {
        if (settled) return;
        settled = true;
        taskContext.signal.removeEventListener('abort', onAbort);
        reject(error);
      }
    );
  });
}

function scheduleProcessingQueue() {
  while (activeProcessingCount < processingConcurrency && processingQueue.length) {
    const task = processingQueue.shift();
    activeProcessingCount += 1;
    activeProcessingTasks.set(task.id, task);
    void persistProcessingQueue();
    void runQueuedProcessingTask(task);
  }
}

async function runQueuedProcessingTask(task) {
  const startedAt = Date.now();
  const taskContext = createProcessingTaskContext(task, startedAt);
  console.log(
    `开始处理队列任务 #${task.id}：${task.label} ${task.messageId}，运行中 ${activeProcessingCount}/${processingConcurrency}，等待 ${processingQueue.length}，单条超时 ${processingTaskTimeoutMs ? formatDurationMs(processingTaskTimeoutMs) : '关闭'}`
  );

  try {
    const taskPromise = task.kind === 'feishu_minutes_share'
      ? processFeishuMinutesShareMessage(task.message, task.sender, { sendInitialReply: false, taskContext })
      : task.kind === 'transcript_document'
        ? processTranscriptDocumentMessage(task.message, task.sender, { sendInitialReply: false, taskContext })
        : processAudioMessage(task.message, task.sender, { sendInitialReply: false, taskContext });
    await withProcessingTaskDeadline(taskPromise, taskContext);
    console.log(`队列任务 #${task.id} 处理完成，耗时 ${formatDurationMs(Date.now() - startedAt)}。`);
    markProcessingCompleted(task.messageId);
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) {
      console.warn(
        `队列任务 #${task.id} 已超时跳过：${task.messageId}，耗时 ${formatDurationMs(Date.now() - startedAt)}，阶段 ${error.stage || '-'}。`
      );
      try {
        await replyText(
          task.messageId,
          `亲爱的，这条${task.label || '内容'}处理超过 ${formatDurationMs(taskContext.timeoutMs)}，我先跳过，继续处理下一条。您可以稍后引用它发送“重新处理”。`,
          task.sender
        );
      } catch (replyError) {
        if (isFeishuMessageWithdrawnError(replyError)) {
          console.warn(`队列任务 #${task.id} 对应消息已撤回，无法回复超时提示：${task.messageId}`);
          return;
        }
        console.error(`队列任务 #${task.id} 回复超时提示失败：`, replyError);
      }
      return;
    }

    if (isFeishuMessageWithdrawnError(error)) {
      console.warn(`队列任务 #${task.id} 对应消息已撤回，跳过回复：${task.messageId}`);
      return;
    }

    console.error(`队列任务 #${task.id} 处理失败：${task.messageId}`, error);
    try {
      await replyText(task.messageId, '这条消息处理失败了，我已经在本地日志里记录错误。', task.sender);
    } catch (replyError) {
      if (isFeishuMessageWithdrawnError(replyError)) {
        console.warn(`队列任务 #${task.id} 对应消息已撤回，无法回复失败提示：${task.messageId}`);
        return;
      }
      console.error(`队列任务 #${task.id} 回复失败提示也失败：`, replyError);
    }
  } finally {
    taskContext.cancelTimer();
    activeProcessingTasks.delete(task.id);
    processingTaskMessageIds.delete(task.messageId);
    activeProcessingCount -= 1;
    await persistProcessingQueue();
    scheduleProcessingQueue();
  }
}

async function enqueueProcessingTask({ message, sender, kind, force = false }) {
  const blockReason = processingBlockReason(message.message_id, force);
  if (blockReason) {
    return { skipped: true, reason: blockReason };
  }

  const id = ++processingTaskSeq;
  const label = processingKindLabel(kind);
  const task = {
    id,
    kind,
    label,
    messageId: message.message_id,
    message,
    sender,
    createdAt: new Date().toISOString(),
    attempts: 0,
  };
  processingQueue.push(task);
  processingTaskMessageIds.add(message.message_id);
  console.log(
    `处理任务已入队 #${id}：${label} ${message.message_id}，发送人：${sender?.name || '未知'}，等待 ${Math.max(0, processingQueue.length - 1)}，运行中 ${activeProcessingCount}/${processingConcurrency}`
  );
  await persistProcessingQueue();
  scheduleProcessingQueue();
  return { id };
}

async function enqueueProcessableMessage(message, sender, kind, options = {}) {
  const blockReason = processingBlockReason(message.message_id, options.force === true);
  if (blockReason === 'pending') {
    console.log(`跳过重复入队：${message.message_id} 已在队列中或正在处理。`);
    if (options.replyOnSkip !== false) {
      await replyText(message.message_id, '亲爱的，这条内容已经在处理队列里了，我会处理完后回复您。', sender);
    }
    return { skipped: true, reason: blockReason };
  }
  if (blockReason === 'recent') {
    console.log(`跳过重复处理：${message.message_id} 刚刚已经处理完成。`);
    if (options.replyOnSkip !== false) {
      await replyText(message.message_id, '亲爱的，这条内容刚处理完成过。如需重新生成，请引用它发送“重新处理”。', sender);
    }
    return { skipped: true, reason: blockReason };
  }

  if (options.sendInitialReply !== false) {
    const initialText = kind === 'transcript_document'
      ? '亲爱的，您的文字记录我已收到，我马上分析处理'
      : '亲爱的，您的录音我已收到，我马上分析处理';
    await replyText(message.message_id, initialText, sender);
  }
  return await enqueueProcessingTask({
    message,
    sender,
    kind,
    force: options.force === true,
  });
}

function uniquePaths(paths) {
  return [...new Set(paths.filter(Boolean))];
}

async function syncBl71ArtifactsToGithub(copiedPaths, date, senderName, originalStem) {
  const uniqueCopiedPaths = uniquePaths(copiedPaths);
  if (!uniqueCopiedPaths.length) {
    return {
      committed: false,
      pushed: false,
      reason: 'no_paths',
    };
  }

  const relativePaths = uniqueCopiedPaths.map(bl71RelativePath);
  await runGit(['add', '--', ...relativePaths], { cwd: BL71_REPO_DIR });

  const status = await runGit(['status', '--porcelain', '--', ...relativePaths], { cwd: BL71_REPO_DIR });
  if (!status.stdout.trim()) {
    return {
      committed: false,
      pushed: false,
      reason: 'no_changes',
    };
  }

  const material = describeBl71Artifacts(relativePaths);
  const commitMessage = `添加 ${formatCompactDate(date)} ${senderName} ${originalStem} ${material}`;
  await runGit(['commit', '-m', commitMessage, '--only', '--', ...relativePaths], { cwd: BL71_REPO_DIR });

  if (parseBoolean(RAW_MATERIAL_GIT_PULL_REBASE, true) || parseBoolean(EXPERIMENTS_GIT_PULL_REBASE, true)) {
    await runGit(['pull', '--rebase', '--autostash'], { cwd: BL71_REPO_DIR });
  }

  let pushed = false;
  if (parseBoolean(RAW_MATERIAL_GIT_PUSH, true) || parseBoolean(EXPERIMENTS_GIT_PUSH, true)) {
    await runGit(['push'], { cwd: BL71_REPO_DIR });
    pushed = true;
  }

  return {
    committed: true,
    pushed,
  };
}

function describeBl71Artifacts(relativePaths) {
  const rels = relativePaths.map((item) => String(item || ''));
  const parts = [];
  if (rels.some((rel) => rel.startsWith('raw_material/'))) {
    parts.push(rawMaterialUploadAudio() ? '录音和逐字稿' : '逐字稿');
  }
  if (rels.some((rel) => rel.startsWith('experiments/'))) {
    parts.push('服务分析报告');
  }
  if (rels.some((rel) => rel.startsWith('knowledge_base/美容师画像/'))) {
    parts.push('美容师画像');
  }
  if (rels.some((rel) => rel.startsWith('knowledge_base/客户画像/'))) {
    parts.push('客户画像');
  }
  if (rels.some((rel) => rel.startsWith('outputs/a_小棉袄/'))) {
    parts.push('小棉袄');
  }
  return uniquePaths(parts).join('、') || '文件';
}

async function archiveServiceAnalysisArtifacts(htmlPath, screenshotPath, date) {
  const targetDir = experimentsDailyDir(date);
  await mkdir(targetDir, { recursive: true });
  const copiedHtmlPath = await copyRawMaterialFile(htmlPath, targetDir);
  const copiedScreenshotPath = await copyRawMaterialFile(screenshotPath, targetDir);
  return {
    targetDir,
    copiedHtmlPath,
    copiedScreenshotPath,
  };
}

async function generateServiceAnalysisReport(transcriptPath, date, senderName, originalStem, messageId, options = {}) {
  if (!serviceAnalysisEnabled()) return null;
  const taskContext = options.taskContext;
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_prepare');

  const outputDir = path.join(transcriptsDir, messageId, 'service_analysis');
  await mkdir(outputDir, { recursive: true });

  const baseName = buildServiceAnalysisFileBase(date, senderName, originalStem);
  const htmlPath = path.join(outputDir, `${baseName}.html`);
  const screenshotPath = path.join(outputDir, `${baseName}.jpg`);

  const html = await runServiceAnalysisHtml(transcriptPath, outputDir, date, senderName, originalStem, { taskContext });
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_write_html');
  await writeFile(htmlPath, html, 'utf8');
  throwIfProcessingTaskExpired(taskContext, 'analysis_screenshot');
  const screenshot = await screenshotHtml(htmlPath, screenshotPath, { taskContext });
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_archive');
  let archived = {};
  let copiedPaths = [];
  let gitResult = { committed: false, pushed: false, archiveSkipped: true };
  if (options.archive !== false) {
    archived = await archiveServiceAnalysisArtifacts(htmlPath, screenshotPath, date);
    copiedPaths = [archived.copiedHtmlPath, archived.copiedScreenshotPath];
    gitResult = options.sync === false
      ? { committed: false, pushed: false, syncSkipped: true }
      : await syncExperimentsToGithub(copiedPaths, date, senderName, originalStem);
  }

  return {
    outputDir,
    htmlPath,
    screenshotPath,
    screenshot,
    copiedPaths,
    ...archived,
    ...gitResult,
  };
}

async function buildProfileUpdateInput({ transcriptPath, analysisHtmlPath, date, senderName, originalStem }) {
  const promptText = await readFile(PROFILE_UPDATE_PROMPT_PATH, 'utf8');
  const maxContextChars = Math.max(20000, parseInteger(PROFILE_UPDATE_MAX_CONTEXT_CHARS, 120000));
  const transcriptText = await readFileIfExists(transcriptPath, 'utf8');
  const analysisHtml = await readFileIfExists(analysisHtmlPath, 'utf8');
  const beauticianProfiles = await readProfileFiles(beauticianProfilesDir());
  const customerProfiles = await readProfileFiles(customerProfilesDir());

  const transcriptBudget = Math.floor(maxContextChars * 0.45);
  const analysisBudget = Math.floor(maxContextChars * 0.25);
  const profilesBudget = Math.max(10000, maxContextChars - transcriptBudget - analysisBudget);
  const profileContext = truncateText(
    [
      formatProfileContext('已有美容师画像', beauticianProfiles),
      '',
      formatProfileContext('已有客户画像', customerProfiles),
    ].join('\n'),
    profilesBudget
  );

  return [
    '请根据下面的画像更新 Prompt、逐字稿、服务分析报告和已有画像，输出画像更新 JSON。',
    '',
    '本次元信息：',
    `- 发送人/归档名：${senderName}`,
    `- 录音/文字记录：${originalStem}`,
    `- 录音时间：${formatChineseDateTime(date)}`,
    `- 今天日期：${formatDateLabel(new Date())}`,
    '',
    '重要要求：',
    '- 只输出 JSON，不要输出 Markdown 代码围栏。',
    '- 如果不能确认客户姓名，不要新建客户画像。',
    '- 如果只能从发送人推断美容师身份，请在 confidence 写 inferred。',
    '- markdown 字段必须是完整文件内容，可以覆盖旧文件。',
    '',
    '--- 画像更新 Prompt ---',
    promptText,
    '',
    '--- 已有画像 ---',
    profileContext,
    '',
    '--- 本次美容师服务分析报告文本 ---',
    truncateText(stripHtmlToText(analysisHtml), analysisBudget),
    '',
    '--- 本次逐字稿 ---',
    truncateText(transcriptText, transcriptBudget),
  ].join('\n');
}

function normalizeProfileMarkdown(name, markdown) {
  const text = String(markdown || '').trim();
  if (!text) return '';
  if (/^#\s+/.test(text)) return `${text}\n`;
  return `# ${name}\n\n${text}\n`;
}

function isConcreteProfileName(name, kind) {
  const text = normalizeEntityName(name);
  if (!text) return false;
  if (kind === 'customer' && /^(客户|顾客|姐姐|亲爱的姐姐|未知|待确认|客户姓名)$/.test(text)) return false;
  if (kind === 'beautician' && /^(美容师|发送人|未知|待确认|美容师姓名)$/.test(text)) return false;
  return true;
}

async function writeProfileUpdateEntries(entries, dir, kind) {
  await mkdir(dir, { recursive: true });
  const updatedPaths = [];
  const skipped = [];
  for (const entry of Array.isArray(entries) ? entries : []) {
    const name = normalizeEntityName(entry?.name);
    if (!isConcreteProfileName(name, kind)) {
      skipped.push(entry?.name || '');
      continue;
    }
    const markdown = normalizeProfileMarkdown(name, entry?.markdown);
    if (!markdown.trim()) {
      skipped.push(name);
      continue;
    }
    const filePath = profilePathFor(dir, name);
    await writeFile(filePath, markdown, 'utf8');
    updatedPaths.push(filePath);
  }
  return { updatedPaths, skipped };
}

async function updateKnowledgeProfilesFromAnalysis({ transcriptPath, analysisHtmlPath, date, senderName, originalStem, messageId }) {
  if (!profileUpdateEnabled()) {
    return { updatedPaths: [], skipped: true };
  }

  const startedAt = Date.now();
  const outputDir = path.join(transcriptsDir, messageId, 'profile_update');
  const input = await buildProfileUpdateInput({
    transcriptPath,
    analysisHtmlPath,
    date,
    senderName,
    originalStem,
  });

  console.log(`画像更新开始：${messageId}`);
  const result = await runCodexTextTask(
    input,
    outputDir,
    'codex_profile_update',
    'codex-profile-update',
    {
      timeoutMs: PROFILE_UPDATE_TIMEOUT_MS,
      reasoningEffort: 'high',
    }
  );
  const json = extractJsonFromAiOutput(result.text, '画像更新 Codex 输出');
  await writeFile(path.join(outputDir, 'profile_update.json'), `${JSON.stringify(json, null, 2)}\n`, 'utf8');

  const beauticianResult = await writeProfileUpdateEntries(
    json.beautician_profiles,
    beauticianProfilesDir(),
    'beautician'
  );
  const customerResult = await writeProfileUpdateEntries(
    json.customer_profiles,
    customerProfilesDir(),
    'customer'
  );
  const updatedPaths = uniquePaths([
    ...beauticianResult.updatedPaths,
    ...customerResult.updatedPaths,
  ]);
  console.log(
    `画像更新完成：${messageId}，更新 ${updatedPaths.length} 个档案，耗时 ${formatDurationMs(Date.now() - startedAt)}。`
  );
  if (json.notes?.length) {
    console.log(`画像更新备注：${json.notes.join('；')}`);
  }
  if (json.alias_suggestions?.length) {
    console.log(`画像疑似别名：${JSON.stringify(json.alias_suggestions)}`);
  }
  return {
    updatedPaths,
    json,
    skipped: [...beauticianResult.skipped, ...customerResult.skipped],
  };
}

function normalizeXiaomianAoCustomerName(raw) {
  return normalizeEntityName(
    String(raw || '')
      .replace(/^(?:帮我|麻烦|请|给|为|写|生成|输出|做|来|发|一份|一个|个|一下)+/g, '')
      .replace(/(?:的|客户|顾客|小棉袄|爱心贴)+$/g, '')
      .replace(/[，。,.!?！？:：；;、"'“”‘’（）()[\]【】]/g, '')
  );
}

function parseXiaomianAoCommand(text) {
  const raw = cleanCommandText(text).replace(/\s+/g, '');
  if (!raw || !/小棉袄/.test(raw)) return null;
  if (!/(写|生成|输出|做|来|发)/.test(raw)) return null;

  const patterns = [
    /(?:给|为)([\u4e00-\u9fffA-Za-z0-9_·]{1,12})(?:写|生成|输出|做|来|发).{0,8}小棉袄/,
    /(?:写|生成|输出|做|来|发)(?:一份|一个|个)?([\u4e00-\u9fffA-Za-z0-9_·]{1,12})(?:的)?小棉袄/,
    /([\u4e00-\u9fffA-Za-z0-9_·]{1,12})(?:的)?小棉袄/,
  ];

  for (const pattern of patterns) {
    const match = raw.match(pattern);
    const customerName = normalizeXiaomianAoCustomerName(match?.[1]);
    if (customerName) return { customerName };
  }
  return null;
}

function compactSearchKey(text) {
  return String(text || '').replace(/\s+/g, '').toLowerCase();
}

function profileMatchesEntity(profile, entityName) {
  const key = compactSearchKey(entityName);
  const fileName = compactSearchKey(path.basename(profile.path, path.extname(profile.path)));
  const body = compactSearchKey(profile.text);
  return fileName === key || fileName.includes(key) || body.includes(key);
}

async function findRelatedTextFilesByKeyword(dirs, keyword, options = {}) {
  const limit = Math.max(1, parseInteger(options.limit, 20));
  const maxCharsPerFile = Math.max(1000, parseInteger(options.maxCharsPerFile, 8000));
  const compactKeyword = compactSearchKey(keyword);
  const extensions = new Set(['.md', '.txt', '.html']);
  const results = [];

  for (const dir of dirs.filter(Boolean)) {
    const files = await listFilesRecursive(dir, extensions);
    for (const filePath of files) {
      if (path.basename(filePath) === '.gitkeep') continue;
      const raw = await readFileIfExists(filePath, 'utf8');
      if (!raw.trim()) continue;
      const ext = path.extname(filePath).toLowerCase();
      const text = ext === '.html' ? stripHtmlToText(raw) : raw;
      const fileNameHit = compactSearchKey(path.basename(filePath)).includes(compactKeyword);
      const bodyHit = compactSearchKey(text).includes(compactKeyword);
      if (!fileNameHit && !bodyHit) continue;
      const fileStat = await stat(filePath).catch(() => ({ mtimeMs: 0 }));
      results.push({
        path: filePath,
        relativePath: bl71RelativePath(filePath),
        fileNameHit,
        mtimeMs: fileStat.mtimeMs || 0,
        text: truncateText(text, maxCharsPerFile),
      });
    }
  }

  return results
    .sort((a, b) => {
      if (a.fileNameHit !== b.fileNameHit) return a.fileNameHit ? -1 : 1;
      return b.mtimeMs - a.mtimeMs;
    })
    .slice(0, limit);
}

function formatRelatedFilesContext(title, files) {
  if (!files.length) return `${title}：未找到直接相关文件。`;
  return [
    `${title}：`,
    ...files.map((file) => [
      '',
      `--- ${file.relativePath} ---`,
      file.text,
    ].join('\n')),
  ].join('\n');
}

async function buildXiaomianAoInput(customerName, sender, message) {
  const promptText = await readFile(XIAOMIAN_AO_PROMPT_PATH, 'utf8');
  const maxContextChars = Math.max(20000, parseInteger(XIAOMIAN_AO_MAX_CONTEXT_CHARS, 100000));
  const customerProfiles = (await readProfileFiles(customerProfilesDir()))
    .filter((profile) => profileMatchesEntity(profile, customerName));
  const beauticianProfiles = sender?.name
    ? (await readProfileFiles(beauticianProfilesDir())).filter((profile) => profileMatchesEntity(profile, sender.name))
    : [];
  const relatedFiles = await findRelatedTextFilesByKeyword(
    [
      RAW_MATERIAL_REPO_DIR,
      SERVICE_ANALYSIS_EXPERIMENTS_DIR,
      XIAOMIAN_AO_OUTPUTS_DIR,
    ],
    customerName,
    {
      limit: parseInteger(XIAOMIAN_AO_SEARCH_FILE_LIMIT, 20),
      maxCharsPerFile: 8000,
    }
  );

  const profileContext = truncateText(
    [
      formatProfileContext(`客户画像：${customerName}`, customerProfiles),
      '',
      formatProfileContext(`触发人相关美容师画像：${sender?.name || '未知'}`, beauticianProfiles),
    ].join('\n'),
    Math.floor(maxContextChars * 0.35)
  );
  const relatedContext = truncateText(
    formatRelatedFilesContext('相关录音文字稿、分析报告和历史小棉袄', relatedFiles),
    Math.floor(maxContextChars * 0.55)
  );

  return {
    hasContext: Boolean(customerProfiles.length || relatedFiles.length),
    input: [
      '请根据下面的“小棉袄标准 Prompt”和客户相关上下文，直接为飞书群回复生成一份简短小棉袄。',
      '',
      '本次飞书请求：',
      `- 请求人：${sender?.name || '未知'}`,
      `- 客户名：${customerName}`,
      `- 请求时间：${formatChineseDateTime(messageDate(message))}`,
      '',
      '本次输出要求：',
      '- 只输出给美容师使用的小棉袄正文。',
      '- 控制在 80-160 个中文字符。',
      '- 不要输出“内部跟进”“使用到的真实细节”等分析字段。',
      '- 不要出现“录音、逐字稿、AI、分析报告、客户画像”等字样。',
      '- 如果上下文里的信息不足，只写稳妥、温柔、不过度具体的关怀，不要编造项目、时间或身体症状。',
      '',
      '--- 小棉袄标准 Prompt ---',
      promptText,
      '',
      '--- 客户/美容师画像 ---',
      profileContext,
      '',
      '--- 相关材料 ---',
      relatedContext,
    ].join('\n'),
    customerProfiles,
    relatedFiles,
  };
}

function cleanXiaomianAoOutput(output) {
  let text = String(output || '').trim();
  const fenced = text.match(/```(?:markdown|md|text)?\s*([\s\S]*?)```/i);
  if (fenced?.[1]) text = fenced[1].trim();
  const section = text.match(/(?:^|\n)#+\s*小棉袄正文\s*\n([\s\S]*?)(?:\n#+\s|$)/);
  if (section?.[1]) text = section[1].trim();
  return text
    .replace(/^["“”']+|["“”']+$/g, '')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

async function archiveXiaomianAo(customerName, body, date, requesterName) {
  await mkdir(XIAOMIAN_AO_OUTPUTS_DIR, { recursive: true });
  const targetDir = path.join(XIAOMIAN_AO_OUTPUTS_DIR, `${formatCompactDate(date)}小棉袄`);
  await mkdir(targetDir, { recursive: true });
  const fileName = `${formatFileTimestamp(date)}-${safeNamePart(customerName)}-小棉袄.md`;
  const filePath = path.join(targetDir, fileName);
  const document = [
    `# ${customerName} 小棉袄`,
    '',
    `> 生成时间：${formatChineseDateTime(date)}`,
    `> 触发人：${requesterName || '未知'}`,
    '',
    body.trim(),
    '',
  ].join('\n');
  await writeFile(filePath, document, 'utf8');
  return filePath;
}

async function generateXiaomianAoForCustomer(customerName, message, sender) {
  const outputDir = path.join(transcriptsDir, message.message_id, 'xiaomian_ao');
  const context = await buildXiaomianAoInput(customerName, sender, message);
  if (!context.hasContext) {
    return {
      skipped: true,
      reason: 'no_context',
    };
  }

  console.log(`小棉袄生成开始：客户=${customerName}，请求人=${sender?.name || '未知'}`);
  const result = await runCodexTextTask(
    context.input,
    outputDir,
    'codex_xiaomian_ao',
    'codex-xiaomian-ao',
    {
      timeoutMs: XIAOMIAN_AO_TIMEOUT_MS,
      reasoningEffort: 'high',
    }
  );
  const body = cleanXiaomianAoOutput(result.text);
  if (!body) throw new Error('XIAOMIAN_AO_EMPTY_OUTPUT');
  await writeFile(path.join(outputDir, 'xiaomian_ao.md'), `${body}\n`, 'utf8');
  const archivePath = await archiveXiaomianAo(customerName, body, messageDate(message), sender?.name || '');
  console.log(`小棉袄生成完成：客户=${customerName}，已保存 ${archivePath}`);
  return {
    body,
    archivePath,
  };
}

async function processXiaomianAoCommand(message, sender, command) {
  if (!xiaomianAoEnabled()) {
    await replyText(message.message_id, '亲爱的，小棉袄生成功能暂未启用。', sender);
    return;
  }

  await replyText(message.message_id, `亲爱的，我来整理 ${command.customerName} 的小棉袄。`, sender);
  let result;
  try {
    result = await generateXiaomianAoForCustomer(command.customerName, message, sender);
  } catch (error) {
    console.error(`生成 ${command.customerName} 小棉袄失败：`, error);
    await replyText(message.message_id, '亲爱的，小棉袄生成时遇到问题，我已在本地日志里记录错误。', sender);
    return;
  }

  if (result?.skipped && result.reason === 'no_context') {
    await replyText(
      message.message_id,
      `亲爱的，我还没找到 ${command.customerName} 的画像或相关录音/报告。可以先处理一条包含这位客户的录音，或把客户画像补到知识库后再让我写。`,
      sender
    );
    return;
  }

  await replyText(message.message_id, result.body, sender);
  if (result?.archivePath) {
    void enqueueGithubSync('小棉袄 GitHub 归档', async () => {
      return await syncBl71ArtifactsToGithub(
        [result.archivePath],
        messageDate(message),
        sender?.name || '未知',
        `${command.customerName}小棉袄`
      );
    });
  }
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

async function uploadImImage(imagePath) {
  const imageStat = await stat(imagePath);
  if (imageStat.size > 10 * 1024 * 1024) {
    throw new Error(`FEISHU_IMAGE_TOO_LARGE:${imageStat.size}`);
  }

  const resp = await client.im.v1.image.create({
    data: {
      image_type: 'message',
      image: await readFile(imagePath),
    },
  });

  const imageKey = resp?.image_key || resp?.data?.image_key;
  if (!imageKey) {
    throw new Error('飞书图片上传成功但没有返回 image_key。');
  }
  return imageKey;
}

async function replyImage(messageId, imagePath) {
  const imageKey = await uploadImImage(imagePath);
  await client.im.v1.message.reply({
    path: { message_id: messageId },
    data: {
      msg_type: 'image',
      content: JSON.stringify({ image_key: imageKey }),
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

function extractRecordingDateFromTranscriptText(text, fallbackDate = null) {
  const raw = String(text || '');
  const recordTimeMatch =
    raw.match(/录音时间[:：]\s*(20\d{2})年\s*(\d{1,2})月\s*(\d{1,2})日[\s\S]{0,40}?(\d{1,2}):(\d{2})/) ||
    raw.match(/录音时间[:：]\s*(20\d{2})[-/.](\d{1,2})[-/.](\d{1,2})[\s\S]{0,40}?(\d{1,2}):(\d{2})/);
  if (recordTimeMatch) {
    return new Date(
      Number(recordTimeMatch[1]),
      Number(recordTimeMatch[2]) - 1,
      Number(recordTimeMatch[3]),
      Number(recordTimeMatch[4]),
      Number(recordTimeMatch[5]),
      0,
      0
    );
  }

  const dateOnlyMatch =
    raw.match(/录音时间[:：]\s*(20\d{2})年\s*(\d{1,2})月\s*(\d{1,2})日/) ||
    raw.match(/录音时间[:：]\s*(20\d{2})[-/.](\d{1,2})[-/.](\d{1,2})/);
  if (dateOnlyMatch) {
    return new Date(
      Number(dateOnlyMatch[1]),
      Number(dateOnlyMatch[2]) - 1,
      Number(dateOnlyMatch[3]),
      0,
      0,
      0,
      0
    );
  }

  return fallbackDate;
}

function isFeishuDocxPermissionError(error) {
  const payload = feishuErrorPayload(error) || error?.feishuPayload || {};
  const text = `${payload.code || error?.feishuCode || ''} ${payload.msg || payload.message || error?.message || ''}`;
  return /99991672|99991663|99991664|403|Access denied|permission|权限|forbidden/i.test(text);
}

async function getFeishuDocxTitle(documentId) {
  try {
    const resp = await client.docx.v1.document.get({
      path: { document_id: documentId },
    });
    if (Number(resp?.code || 0) !== 0) return '';
    return resp?.data?.document?.title || '';
  } catch (error) {
    console.warn(`读取飞书文档标题失败：${documentId}`, feishuErrorPayload(error) || error?.message || error);
    return '';
  }
}

async function downloadFeishuTranscriptDocument(documentShare, messageId, options = {}) {
  const taskContext = options.taskContext;
  throwIfProcessingTaskExpired(taskContext, 'transcript_document_fetch');
  const outputDir = path.join(transcriptsDir, messageId);
  await mkdir(outputDir, { recursive: true });

  const resp = await client.docx.v1.document.rawContent({
    path: { document_id: documentShare.documentId },
    params: { lang: 1 },
  });
  if (Number(resp?.code || 0) !== 0) {
    throw feishuApiError(`飞书文档纯文本读取失败：${resp?.code || '-'} ${resp?.msg || ''}`, resp, 200);
  }

  const transcriptText = String(resp?.data?.content || '').trim();
  if (!transcriptText) {
    throw new Error('FEISHU_DOCX_EMPTY_CONTENT');
  }

  const title = await getFeishuDocxTitle(documentShare.documentId)
    || documentShare.title
    || '文字记录';
  const segments = parseFeishuTranscriptSegments(transcriptText);
  const recordedAt = extractRecordingDateFromTranscriptText(transcriptText, null);
  const rawPayload = {
    created_at: new Date().toISOString(),
    engine: 'feishu transcript document',
    input_document_url: documentShare.documentUrl,
    document: {
      document_id: documentShare.documentId,
      title,
    },
    artifacts: {
      transcript: transcriptText,
    },
    segments,
    raw_asr: {
      duration: segments.length ? Math.max(...segments.map((segment) => Number(segment.end) || 0)) : 0,
      transcript: transcriptText,
    },
  };
  const rawJsonPath = path.join(outputDir, 'transcript_raw.json');
  await writeFile(path.join(outputDir, 'feishu_docx_transcript.json'), JSON.stringify(rawPayload, null, 2), 'utf8');
  await writeFile(rawJsonPath, JSON.stringify(rawPayload, null, 2), 'utf8');
  await writeFile(path.join(outputDir, 'transcript.txt'), `${transcriptText}\n`, 'utf8');
  throwIfProcessingTaskExpired(taskContext, 'transcript_document_fetch');

  return {
    text: `${transcriptText}\n`,
    outputDir,
    rawJsonPath,
    title,
    recordedAt,
  };
}

async function processAudioMessage(message, sender, options = {}) {
  const taskContext = options.taskContext;
  const attachment = getAttachment(message);
  if (!attachment) return;

  throwIfProcessingTaskExpired(taskContext, 'audio_start');
  console.log(`收到音频/媒体消息：${message.message_id}，发送人：${sender?.name || '未知'} (${sender?.id || 'no-id'})`);
  if (options.sendInitialReply !== false) {
    await replyText(message.message_id, '亲爱的，您的录音我已收到，我马上分析处理', sender);
  }

  const filePath = await downloadMessageResource(message, attachment, sender);
  throwIfProcessingTaskExpired(taskContext, 'audio_download');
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
    throwIfProcessingTaskExpired(taskContext, 'audio_transcribe');
    transcription = await transcribeAudio(filePath, message.message_id, { taskContext });
    throwIfProcessingTaskExpired(taskContext, 'audio_transcribe');
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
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
    if (error.message?.startsWith('FEISHU_MINUTES_CONFIG_MISSING:')) {
      const missing = error.message.split(':')[1];
      await replyText(
        message.message_id,
        `录音已经下载成功，但飞书妙记用户授权还没配置完整，缺少：${missing}。请先在电脑上运行 npm run auth:feishu-minutes 完成授权。`,
        sender
      );
      return;
    }
    if (error.message?.startsWith('FEISHU_MINUTES_FILE_TOO_LARGE:')) {
      const [, size, maxBytes] = error.message.split(':');
      await replyText(
        message.message_id,
        `录音已经下载成功，但文件太大，超过飞书妙记当前上传限制：${size} bytes / ${maxBytes} bytes。`,
        sender
      );
      return;
    }
    if (error.message === 'FEISHU_MINUTES_WEB_COOKIE_MISSING') {
      await replyText(
        message.message_id,
        '录音已经下载成功，但大文件需要走飞书妙记网页端原文件上传链路。请先在 .env 配置 FEISHU_MINUTES_WEB_COOKIE 后重启机器人。',
        sender
      );
      return;
    }
    if (error.message === 'FEISHU_MINUTES_WEB_COOKIE_MISSING_BV_CSRF_TOKEN') {
      await replyText(
        message.message_id,
        '录音已经下载成功，但 FEISHU_MINUTES_WEB_COOKIE 里缺少 bv_csrf_token，请从飞书妙记网页请求里复制完整 cookie。',
        sender
      );
      return;
    }
    if (error.message === 'FEISHU_MINUTES_WEB_QUOTA_EXCEEDED') {
      await replyText(
        message.message_id,
        '录音已经下载成功，但飞书妙记网页端提示妙记空间额度不足，请清理妙记空间后再处理。',
        sender
      );
      return;
    }
    if (Number(error?.feishuCode) === 1061043) {
      await replyText(
        message.message_id,
        '录音已经下载成功，但飞书云空间仍提示文件超过上传限制。我已在本地日志里记录错误；大文件需要配置 FEISHU_MINUTES_WEB_COOKIE 后走飞书妙记网页端原文件上传链路。',
        sender
      );
      return;
    }
    throw error;
  }

  await processCompletedTranscription({
    message,
    sender,
    transcription,
    originalStem: stemOf(attachment.fileName),
    audioDate: messageDate(message),
    audioPath: filePath,
    taskContext,
  });
}

async function processFeishuMinutesShareMessage(message, sender, options = {}) {
  const taskContext = options.taskContext;
  const minuteShare = extractFeishuMinuteShare(message);
  if (!minuteShare) return false;

  throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_share_start');
  console.log(
    `收到飞书妙记分享消息：${message.message_id}，token=${minuteShare.minuteToken}，发送人：${sender?.name || '未知'} (${sender?.id || 'no-id'})`
  );
  if (options.sendInitialReply !== false) {
    await replyText(message.message_id, '亲爱的，您的录音我已收到，我马上分析处理', sender);
  }

  let transcription;
  try {
    transcription = await transcribeFeishuMinuteShare(minuteShare, message.message_id, { taskContext });
    throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_share_transcribe');
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    if (error.message?.startsWith('FEISHU_MINUTES_CONFIG_MISSING:')) {
      const missing = error.message.split(':')[1];
      await replyText(
        message.message_id,
        `这条飞书妙记已经识别到，但飞书妙记用户授权还没配置完整，缺少：${missing}。请先在电脑上运行 npm run auth:feishu-minutes 完成授权。`,
        sender
      );
      return true;
    }
    if (Number(error?.feishuCode) === 230027 || Number(error?.feishuCode) === 230028) {
      await replyText(
        message.message_id,
        '这条飞书妙记已经识别到，但当前授权账号没有读取权限。请确认妙记已对当前账号开放访问后再试。',
        sender
      );
      return true;
    }
    console.error(`处理飞书妙记分享失败：${message.message_id}`, error);
    await replyText(
      message.message_id,
      '这条飞书妙记暂时无法读取逐字稿，我已在本地日志里记录错误。',
      sender
    );
    return true;
  }

  await processCompletedTranscription({
    message,
    sender,
    transcription,
    originalStem: stemOf(transcription.title || minuteShare.title || '飞书妙记', '飞书妙记'),
    audioDate: messageDate(message),
    audioPath: null,
    taskContext,
  });
  return true;
}

async function processTranscriptDocumentMessage(message, sender, options = {}) {
  const taskContext = options.taskContext;
  const documentShare = extractFeishuTranscriptDocument(message);
  if (!documentShare) return false;

  throwIfProcessingTaskExpired(taskContext, 'transcript_document_start');
  console.log(
    `收到飞书文字记录文档：${message.message_id}，document=${documentShare.documentId}，发送人：${sender?.name || '未知'} (${sender?.id || 'no-id'})`
  );
  if (options.sendInitialReply !== false) {
    await replyText(message.message_id, '亲爱的，您的文字记录我已收到，我马上分析处理', sender);
  }

  let transcription;
  try {
    transcription = await downloadFeishuTranscriptDocument(documentShare, message.message_id, { taskContext });
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    if (isFeishuDocxPermissionError(error)) {
      await replyText(
        message.message_id,
        '这条文字记录已经识别到，但当前应用还没有读取飞书文档的权限，或这篇文档没有授权给机器人访问。请开通 docx:document:readonly 权限，并确认文档对 AI Coach 可访问。',
        sender
      );
      return true;
    }
    if (error.message === 'FEISHU_DOCX_EMPTY_CONTENT') {
      await replyText(message.message_id, '这条文字记录已经识别到，但文档里没有读取到可用文字。', sender);
      return true;
    }
    console.error(`处理飞书文字记录文档失败：${message.message_id}`, error);
    await replyText(
      message.message_id,
      '这条文字记录暂时无法下载正文，我已在本地日志里记录错误。',
      sender
    );
    return true;
  }

  await processCompletedTranscription({
    message,
    sender,
    transcription,
    originalStem: stemOf(transcription.title || documentShare.title || '文字记录', '文字记录'),
    audioDate: transcription.recordedAt || messageDate(message),
    audioPath: null,
    taskContext,
  });
  return true;
}

async function processCompletedTranscription({
  message,
  sender,
  transcription,
  originalStem,
  audioDate,
  audioPath = null,
  taskContext = null,
}) {
  throwIfProcessingTaskExpired(taskContext, 'transcription_complete');
  const text = transcription.text || '';
  if (!text.trim()) {
    await replyText(message.message_id, '转写完成，但没有识别到可用文本。', sender);
    return;
  }

  const senderName = safeNamePart(sender?.name);
  const transcriptFileName = buildTranscriptFileName(audioDate, senderName, originalStem);
  const transcriptDocument = await buildTranscriptDocument(transcription, text, audioDate);
  const transcriptPath = await saveTranscript(message.message_id, transcriptDocument, transcriptFileName);
  throwIfProcessingTaskExpired(taskContext, 'transcript_save');
  if (transcription.outputDir) {
    await writeFile(path.join(transcription.outputDir, transcriptFileName), transcriptDocument, 'utf8');
  }
  console.log(`逐字稿已保存到 ${transcriptPath}`);

  const rawMaterialArchivePromise = archiveRawMaterial(
    audioPath,
    transcriptPath,
    audioDate,
    senderName,
    originalStem,
    { sync: false }
  )
    .then((result) => {
      if (result?.targetDir) {
        console.log(`逐字稿已复制到 GitHub 工程目录：${result.targetDir}`);
      }
      return result;
    })
    .catch((error) => {
      console.error('复制逐字稿到 GitHub 工程目录失败：', error);
      return { error };
    });

  let analysisResult = null;
  let analysisError = null;
  try {
    throwIfProcessingTaskExpired(taskContext, 'service_analysis');
    analysisResult = await generateServiceAnalysisReport(
      transcriptPath,
      audioDate,
      senderName,
      originalStem,
      message.message_id,
      { sync: false, archive: false, taskContext }
    );
    throwIfProcessingTaskExpired(taskContext, 'service_analysis');
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    analysisError = error;
    console.error('生成美容师服务分析报告失败：', error);
  }

  if (analysisError) {
    throwIfProcessingTaskExpired(taskContext, 'reply_analysis_error');
    await replyText(message.message_id, '亲爱的，分析处理时遇到问题，我已在本地日志里记录错误。', sender);
    return;
  }

  if (!analysisResult) {
    throwIfProcessingTaskExpired(taskContext, 'reply_no_analysis');
    await replyText(message.message_id, '亲爱的，逐字稿已生成，但美容师服务分析功能暂未启用。', sender);
    return;
  }

  throwIfProcessingTaskExpired(taskContext, 'reply_analysis_complete');
  await replyText(message.message_id, '亲爱的，我已分析处理完成，请您查收', sender);
  try {
    throwIfProcessingTaskExpired(taskContext, 'reply_analysis_image');
    await replyImage(message.message_id, analysisResult.screenshotPath);
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    console.error('发送美容师服务分析报告截图失败：', error);
    await replyText(message.message_id, '服务分析截图生成成功，但发送到飞书失败，我已在本地日志里记录错误。', sender);
  }
  console.log('美容师服务分析报告已优先发送到飞书群，GitHub 归档转入后台。');

  void enqueueGithubSync('GitHub 归档', async () => {
    const rawMaterialArchive = await rawMaterialArchivePromise;
    const rawMaterialError = rawMaterialArchive?.error || null;
    const rawMaterialResult = rawMaterialError ? null : rawMaterialArchive;

    if (rawMaterialError) {
      console.error('逐字稿未能复制到 GitHub 工程目录，跳过本次逐字稿归档推送。');
    }

    let analysisArchive = null;
    try {
      analysisArchive = await archiveServiceAnalysisArtifacts(
        analysisResult.htmlPath,
        analysisResult.screenshotPath,
        audioDate
      );
      console.log(`美容师服务分析报告已复制到 GitHub experiments：${analysisArchive.targetDir}`);
    } catch (error) {
      console.error('复制美容师服务分析报告到 GitHub experiments 失败：', error);
    }

    let profileUpdatePaths = [];
    try {
      const profileUpdate = await updateKnowledgeProfilesFromAnalysis({
        transcriptPath,
        analysisHtmlPath: analysisResult.htmlPath,
        date: audioDate,
        senderName,
        originalStem,
        messageId: message.message_id,
      });
      profileUpdatePaths = profileUpdate?.updatedPaths || [];
      if (profileUpdatePaths.length) {
        console.log(`本次画像更新文件：${profileUpdatePaths.map(bl71RelativePath).join('，')}`);
      } else {
        console.log('本次画像更新无新增文件变更。');
      }
    } catch (error) {
      console.error('自动更新美容师/客户画像失败：', error);
    }

    const githubArtifactPaths = [
      ...(rawMaterialResult?.copiedPaths || []),
      analysisArchive?.copiedHtmlPath,
      analysisArchive?.copiedScreenshotPath,
      ...profileUpdatePaths,
    ].filter(Boolean);
    if (!githubArtifactPaths.length) {
      console.error('GitHub 后台归档没有可提交文件，跳过本次推送。');
      return { committed: false, pushed: false, reason: 'no_paths' };
    }

    const gitResult = await syncBl71ArtifactsToGithub(
      githubArtifactPaths,
      audioDate,
      senderName,
      originalStem
    );
    if (gitResult.pushed) {
      console.log('逐字稿和美容师服务分析报告已后台上传到 GitHub。');
    } else if (gitResult.committed) {
      console.log('逐字稿和美容师服务分析报告已后台提交到 GitHub 仓库本地分支。');
    } else {
      console.log(`GitHub 后台归档无新增变更：${gitResult.reason || 'unknown'}`);
    }
    return gitResult;
  });
}

async function processSenderDateBatchCommand(message, sender, command) {
  const matches = await findProcessableMessagesBySenderAndDate(message, command);
  if (!matches.length) {
    await replyText(
      message.message_id,
      `亲爱的，我没有在 ${command.label} 找到 ${command.senderQuery} 发送的可处理录音/妙记/文字记录。`,
      sender
    );
    return true;
  }

  const queued = [];
  const skipped = [];
  for (const item of matches) {
    const result = await enqueueProcessableMessage(item.message, item.sender, item.kind, {
      force: command.force,
      sendInitialReply: false,
      replyOnSkip: false,
    });
    if (result?.skipped) {
      skipped.push({ ...item, reason: result.reason });
    } else {
      queued.push({ ...item, taskId: result?.id });
    }
  }

  const queuedLines = formatBatchSelectionLines(queued, 8);
  const moreText = queued.length > queuedLines.length ? `\n还有 ${queued.length - queuedLines.length} 条已入队。` : '';
  const forceText = command.force ? '，本次为重新处理' : '';
  await replyText(
    message.message_id,
    [
      `亲爱的，${command.label} ${command.senderQuery} 的批量处理已触发${forceText}。`,
      `匹配到：${matches.length} 条；已加入队列：${queued.length} 条；跳过重复/刚处理：${skipped.length} 条；当前等待：${processingQueue.length} 条。`,
      queuedLines.length ? `\n本次入队：\n${queuedLines.join('\n')}${moreText}` : '',
    ].filter(Boolean).join('\n'),
    sender
  );
  return true;
}

async function processBatchProcessCommand(message, sender, command) {
  const matches = await findRecentProcessableMessagesBefore(message, command);
  if (!matches.length) {
    await replyText(
      message.message_id,
      `亲爱的，我在最近 ${command.lookbackHours} 小时内没有找到可处理的录音/音频文件、飞书妙记或文字记录。`,
      sender
    );
    return true;
  }

  const orderedMatches = [...matches].reverse();
  const queued = [];
  const skipped = [];
  for (const item of orderedMatches) {
    const result = await enqueueProcessableMessage(item.message, item.sender, item.kind, {
      force: command.force,
      sendInitialReply: false,
      replyOnSkip: false,
    });
    if (result?.skipped) {
      skipped.push({ ...item, reason: result.reason });
    } else {
      queued.push({ ...item, taskId: result?.id });
    }
  }

  const queuedLines = queued.slice(0, 8).map((item, index) => {
    return `${index + 1}. ${item.sender?.name || '未知'} - ${item.label}`;
  });
  const moreText = queued.length > queuedLines.length ? `\n还有 ${queued.length - queuedLines.length} 条已入队。` : '';
  const sameSenderText = command.sameSenderOnly ? '（已按最近录音的发送人过滤）' : '';
  const forceText = command.force ? '，本次为重新处理' : '';
  const body = [
    `亲爱的，批量处理已触发${sameSenderText}${forceText}。`,
    `已加入队列：${queued.length} 条；跳过重复/刚处理：${skipped.length} 条；当前等待：${processingQueue.length} 条。`,
    queuedLines.length ? `\n本次入队：\n${queuedLines.join('\n')}${moreText}` : '',
  ].filter(Boolean).join('\n');
  await replyText(message.message_id, body, sender);
  return true;
}

async function processExplicitMessageIdBatchCommand(message, sender, messageIds, options = {}) {
  const items = [];
  for (const messageId of messageIds) {
    try {
      const item = await getMessageItem(messageId);
      const candidate = normalizeFetchedMessage(item);
      const kind = candidate ? processableMessageKind(candidate) : null;
      if (!candidate || !kind) {
        items.push({ messageId, skipped: true, reason: 'not_processable' });
        continue;
      }
      const candidateSender = await resolveSenderName(senderFromMessageItem(item), candidate);
      items.push({
        message: candidate,
        sender: candidateSender,
        kind,
        label: processableMessageLabel(candidate, kind),
      });
    } catch (error) {
      console.warn(`无法读取指定消息 ${messageId}：`, error?.response?.data || error?.message || error);
      items.push({ messageId, skipped: true, reason: 'fetch_failed' });
    }
  }

  const queued = [];
  const skipped = items.filter((item) => item.skipped);
  for (const item of items.filter((candidate) => !candidate.skipped)) {
    const result = await enqueueProcessableMessage(item.message, item.sender, item.kind, {
      force: options.force === true,
      sendInitialReply: false,
      replyOnSkip: false,
    });
    if (result?.skipped) {
      skipped.push({ ...item, reason: result.reason });
    } else {
      queued.push({ ...item, taskId: result?.id });
    }
  }

  const queuedLines = formatBatchSelectionLines(queued, 8);
  const body = [
    `亲爱的，指定录音批量处理已触发。`,
    `已加入队列：${queued.length} 条；跳过：${skipped.length} 条；当前等待：${processingQueue.length} 条。`,
    queuedLines.length ? `\n本次入队：\n${queuedLines.join('\n')}` : '',
  ].filter(Boolean).join('\n');
  await replyText(message.message_id, body, sender);
  return true;
}

async function processBatchSelectionCommand(message, sender, command) {
  const key = batchSelectionKey(message, sender);
  const entries = getBatchSelection(key);

  if (command.action === 'clear') {
    batchSelections.delete(key);
    await persistBatchSelections();
    await replyText(message.message_id, '亲爱的，批量处理清单已清空。', sender);
    return true;
  }

  if (command.action === 'list') {
    if (!entries.length) {
      await replyText(message.message_id, '亲爱的，当前批量处理清单还是空的。引用录音发送“加入批量”就可以添加。', sender);
      return true;
    }
    const lines = formatBatchSelectionLines(entries);
    const moreText = entries.length > lines.length ? `\n还有 ${entries.length - lines.length} 条。` : '';
    await replyText(message.message_id, `亲爱的，当前批量处理清单有 ${entries.length} 条：\n${lines.join('\n')}${moreText}`, sender);
    return true;
  }

  if (command.action === 'add' || command.action === 'remove') {
    const referencedMessage = await getReferencedProcessableMessage(message, { allowRecentFallback: false });
    if (!referencedMessage) {
      await replyText(message.message_id, '亲爱的，请先引用一条录音/音频文件/飞书妙记/文字记录，再发送“加入批量”。', sender);
      return true;
    }

    if (command.action === 'remove') {
      const nextEntries = entries.filter((entry) => entry.message.message_id !== referencedMessage.message.message_id);
      setBatchSelection(key, nextEntries);
      await persistBatchSelections();
      await replyText(message.message_id, `亲爱的，已从批量处理清单移出这条录音。当前清单 ${nextEntries.length} 条。`, sender);
      return true;
    }

    if (entries.some((entry) => entry.message.message_id === referencedMessage.message.message_id)) {
      await replyText(message.message_id, `亲爱的，这条已经在批量处理清单里了。当前清单 ${entries.length} 条。`, sender);
      return true;
    }
    if (entries.length >= batchSelectionMaxItems) {
      await replyText(message.message_id, `亲爱的，批量处理清单最多 ${batchSelectionMaxItems} 条。可以先发送“开始处理清单”，或“清空批量清单”后重新选择。`, sender);
      return true;
    }

    const nextEntry = {
      message: referencedMessage.message,
      sender: referencedMessage.sender,
      kind: referencedMessage.kind,
      label: processableMessageLabel(referencedMessage.message, referencedMessage.kind),
      addedAt: new Date().toISOString(),
    };
    entries.push(nextEntry);
    setBatchSelection(key, entries);
    await persistBatchSelections();
    await replyText(
      message.message_id,
      `亲爱的，已加入批量处理清单：${nextEntry.sender?.name || '未知'} - ${nextEntry.label}。当前清单 ${entries.length} 条，选完发送“开始处理清单”。`,
      sender
    );
    return true;
  }

  if (command.action === 'start') {
    if (!entries.length) {
      await replyText(message.message_id, '亲爱的，当前批量处理清单是空的。请先引用录音发送“加入批量”。', sender);
      return true;
    }

    const queued = [];
    const skipped = [];
    for (const entry of entries) {
      const result = await enqueueProcessableMessage(entry.message, entry.sender, entry.kind, {
        force: command.force === true,
        sendInitialReply: false,
        replyOnSkip: false,
      });
      if (result?.skipped) {
        skipped.push({ ...entry, reason: result.reason });
      } else {
        queued.push({ ...entry, taskId: result?.id });
      }
    }

    batchSelections.delete(key);
    await persistBatchSelections();
    const lines = formatBatchSelectionLines(queued, 8);
    const moreText = queued.length > lines.length ? `\n还有 ${queued.length - lines.length} 条已入队。` : '';
    const forceText = command.force ? '，本次为重新处理' : '';
    await replyText(
      message.message_id,
      [
        `亲爱的，批量处理清单已开始${forceText}。`,
        `已加入队列：${queued.length} 条；跳过重复/刚处理：${skipped.length} 条；当前等待：${processingQueue.length} 条。`,
        lines.length ? `\n本次入队：\n${lines.join('\n')}${moreText}` : '',
      ].filter(Boolean).join('\n'),
      sender
    );
    return true;
  }

  return false;
}

async function processTextMessage(message, sender) {
  const content = parseJson(message.content);
  const rawText = String(content.text || '').trim();
  const text = rawText.toLowerCase();

  const explicitMessageIds = extractExplicitMessageIds(text);
  if (explicitMessageIds.length && isManualProcessCommand(text)) {
    await processExplicitMessageIdBatchCommand(message, sender, explicitMessageIds, {
      force: isForceProcessCommand(text),
    });
    return;
  }

  const senderDateBatchCommand = parseSenderDateBatchCommand(text);
  if (senderDateBatchCommand) {
    await processSenderDateBatchCommand(message, sender, senderDateBatchCommand);
    return;
  }
  if (parseCommandDateSpec(text) && isManualProcessCommand(text) && /录音|音频|妙记|文字记录|逐字稿|文稿/.test(text)) {
    await replyText(
      message.message_id,
      '亲爱的，我识别到了日期，但没有识别到要筛选的发送人。可以这样发：批量处理妃妃 7月25日录音。',
      sender
    );
    return;
  }

  const batchSelectionCommand = parseBatchSelectionCommand(text);
  if (batchSelectionCommand) {
    await processBatchSelectionCommand(message, sender, batchSelectionCommand);
    return;
  }

  const batchCommand = parseBatchProcessCommand(text);
  if (batchCommand) {
    await processBatchProcessCommand(message, sender, batchCommand);
    return;
  }

  const xiaomianAoCommand = parseXiaomianAoCommand(rawText);
  if (xiaomianAoCommand) {
    await processXiaomianAoCommand(message, sender, xiaomianAoCommand);
    return;
  }

  if (isManualProcessCommand(text)) {
    const force = isForceProcessCommand(text);
    const referencedMessage = await getReferencedProcessableMessage(message);
    if (referencedMessage) {
      console.log(
        `收到手动补处理指令：${message.message_id} -> ${referencedMessage.message.message_id}，类型=${referencedMessage.kind}，原发送人：${referencedMessage.sender?.name || '未知'}`
      );
      await enqueueProcessableMessage(
        referencedMessage.message,
        referencedMessage.sender,
        referencedMessage.kind,
        { force }
      );
      return;
    }

    if (collectReferencedMessageIds(message).length) {
      await replyText(message.message_id, '我看到了引用消息，但引用的不是可处理的录音/音频文件、飞书妙记或文字记录。', sender);
      return;
    }
  }

  const kind = processableMessageKind(message);
  if (kind === 'feishu_minutes_share' || kind === 'transcript_document') {
    await enqueueProcessableMessage(message, sender, kind);
    return;
  }

  if (!['ping', '测试', 'help', '帮助'].includes(text)) return;

  await replyText(
    message.message_id,
    '我在线。把录音、飞书妙记或文字记录发到这个会话里，或引用一条录音/妙记/文字记录并发送“处理”，我会生成逐字稿、产出美容师服务分析报告，并归档到 GitHub。也可以发送“批量处理最近5条录音”；如果想指定几条，逐条引用录音发送“加入批量”，选完发送“开始处理清单”。需要小棉袄时，可以说“帮我写一份徐姐的小棉袄”。',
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

    const kind = processableMessageKind(message);
    if (kind) {
      await enqueueProcessableMessage(message, sender, kind);
      return;
    }

    if (!getAttachment(message)) {
      console.log(
        `收到暂不处理消息：${message.message_id}，类型=${message.message_type || 'unknown'}，content=${String(message.content || '').slice(0, 500)}`
      );
      return;
    }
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
console.log(`服务分析：${serviceAnalysisEnabled() ? serviceAnalysisProvider() : '未启用'}`);
console.log(`画像自动更新：${profileUpdateEnabled() ? '启用' : '未启用'}`);
console.log(`小棉袄按客户生成：${xiaomianAoEnabled() ? '启用' : '未启用'}`);
console.log(`录音处理队列并发数：${processingConcurrency}`);
console.log(`单条录音处理超时：${processingTaskTimeoutMs ? formatDurationMs(processingTaskTimeoutMs) : '关闭'}`);
console.log(`录音处理队列状态文件：${processingQueueStatePath}`);
console.log(`批量处理清单状态文件：${batchSelectionStatePath}`);
console.log(`Git 命令超时：${gitCommandTimeoutMs ? formatDurationMs(gitCommandTimeoutMs) : '关闭'}`);
if (serviceAnalysisEnabled() && serviceAnalysisProvider() === 'codex') {
  console.log(`Codex 分析模型：${CODEX_MODEL || '默认'} / effort=${CODEX_REASONING_EFFORT || '默认'}`);
}
if (isVolcengineProvider()) {
  console.log(`豆包语音妙记文件来源：${volcengineFileSource()}`);
  console.log(`豆包语音妙记保留原始媒体文件：${parseBoolean(VOLCENGINE_LARK_MINUTES_KEEP_ORIGINAL_MEDIA, false) ? '是' : '否'}`);
  console.log(`豆包语音妙记默认说话人数：${formatSpeakerCountForLog(parseSpeakerCountValue(VOLCENGINE_LARK_MINUTES_NUMBER_OF_SPEAKER, 0))}`);
}
if (isFeishuMinutesProvider()) {
  console.log(`飞书妙记：启用`);
  console.log(`飞书妙记 Drive 目录：${FEISHU_MINUTES_DRIVE_FOLDER_TOKEN || '授权用户云空间根目录'}`);
}
console.log(`GitHub 归档：${rawMaterialSyncEnabled() ? RAW_MATERIAL_REPO_DIR : '未启用'}`);
console.log('提示：在飞书里发送“测试”或“ping”可以检查机器人是否在线。');

await restoreProcessingQueue();
await restoreBatchSelections();
startPublicFileServerIfNeeded();
wsClient.start({ eventDispatcher });
scheduleProcessingQueue();
