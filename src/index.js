import * as Lark from '@larksuiteoapi/node-sdk';
import axios from 'axios';
import dotenv from 'dotenv';
import FormData from 'form-data';
import OpenAI from 'openai';
import { TosClient, TosClientError, TosServerError } from '@volcengine/tos-sdk';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { copyFile, mkdir, open, readFile, readdir, rename, stat, unlink, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import path from 'node:path';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, '..');
dotenv.config({ path: path.join(rootDir, '.env') });

for (const stream of [process.stdout, process.stderr]) {
  stream.on('error', (error) => {
    if (error?.code === 'EPIPE') return;
    throw error;
  });
}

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
  PROCESSING_COMPLETED_HISTORY_ENABLED = 'true',
  PROCESSING_COMPLETED_HISTORY_MAX_ITEMS = '5000',
  PROCESSING_TASK_TIMEOUT_MS = String(45 * 60 * 1000),
  PROCESSING_AUTO_CATCHUP_ENABLED = 'true',
  PROCESSING_AUTO_CATCHUP_INTERVAL_MS = '60000',
  PROCESSING_AUTO_CATCHUP_MAX_PER_CHAT = '20',
  PROCESSING_AUTO_CATCHUP_STARTUP_LOOKBACK_MS = '0',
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
  FEISHU_FILE_DOWNLOAD_TIMEOUT_MS = '180000',
  FEISHU_FILE_DOWNLOAD_MAX_ATTEMPTS = '3',
  FEISHU_FILE_DOWNLOAD_RANGE_BLOCK_BYTES = String(8 * 1024 * 1024),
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
  FEISHU_MINUTES_WEB_UPLOAD_BLOCK_TIMEOUT_MS = '45000',
  FEISHU_MINUTES_WEB_UPLOAD_BLOCK_MAX_ATTEMPTS = '3',
  FEISHU_MINUTES_WEB_UPLOAD_LANGUAGE = 'mixed',
  BL71_REPO_DIR = path.resolve(rootDir, '../BL71_AI4Beauty'),
  AI_ANALYSIS_ENABLED = 'true',
  SERVICE_ANALYSIS_PROVIDER = 'codex',
  SERVICE_ANALYSIS_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/美容师服务分析_prompt.md'),
  SERVICE_ANALYSIS_EXPERIMENTS_DIR = path.resolve(rootDir, '../BL71_AI4Beauty/experiments'),
  SERVICE_ANALYSIS_DAILY_DIR_SUFFIX = '美容师服务分析',
  SERVICE_ANALYSIS_REPORT_FILE_SUFFIX = '美容师服务分析报告',
  DAILY_REVIEW_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/当日复盘总结_prompt.md'),
  DAILY_REVIEW_DAILY_DIR_SUFFIX = '当日复盘总结',
  DAILY_REVIEW_REPORT_FILE_SUFFIX = '当日复盘总结报告',
  RECORDING_TYPE_DETECTION_ENABLED = 'true',
  RECORDING_TYPE_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/录音类型识别_prompt.md'),
  RECORDING_TYPE_TIMEOUT_MS = '180000',
  RECORDING_TYPE_MAX_TRANSCRIPT_CHARS = '24000',
  RECORDING_TYPE_RULE_CONFIDENCE_THRESHOLD = '0.88',
  RECORDING_TYPE_AI_CONFIDENCE_THRESHOLD = '0.75',
  PROFILE_UPDATE_ENABLED = 'true',
  PROFILE_UPDATE_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/美容师画像和客户画像更新_prompt.md'),
  PROFILE_UPDATE_TIMEOUT_MS = '900000',
  PROFILE_UPDATE_MAX_CONTEXT_CHARS = '120000',
  CUSTOMER_PROFILE_V3_ENABLED = 'true',
  CUSTOMER_PROFILE_V3_PIPELINE_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/scripts/customer-profile-v3-pipeline.mjs'),
  CUSTOMER_PROFILE_V3_DEPLOY_ENABLED = 'true',
  CUSTOMER_PROFILE_V3_TIMEOUT_MS = '1800000',
  XIAOMIAN_AO_ENABLED = 'true',
  XIAOMIAN_AO_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/小棉袄_标准_prompt.md'),
  XIAOMIAN_AO_OUTPUTS_DIR = path.resolve(rootDir, '../BL71_AI4Beauty/outputs/a_小棉袄'),
  XIAOMIAN_AO_TIMEOUT_MS = '600000',
  XIAOMIAN_AO_MAX_CONTEXT_CHARS = '100000',
  XIAOMIAN_AO_SEARCH_FILE_LIMIT = '20',
  APPOINTMENT_REMINDER_ENABLED = 'true',
  APPOINTMENT_REMINDER_PROMPT_PATH = path.resolve(rootDir, '../BL71_AI4Beauty/prompts/客情提醒_prompt.md'),
  APPOINTMENT_REMINDER_DAILY_DIR_SUFFIX = '客情提醒',
  APPOINTMENT_REMINDER_TIMEOUT_MS = '600000',
  APPOINTMENT_REMINDER_MAX_CONTEXT_CHARS = '60000',
  APPOINTMENT_REMINDER_SEARCH_FILE_LIMIT = '6',
  APPOINTMENT_REMINDER_IMAGE_OCR_REASONING_EFFORT = 'medium',
  APPOINTMENT_REMINDER_HTML_REASONING_EFFORT = 'high',
  APPOINTMENT_REMINDER_TEST_CHAT_IDS = '',
  FEISHU_AI_COACH_LOG_FILE = path.join(rootDir, 'logs', 'feishu-ai-coach.log'),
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
const LOCAL_IMAGE_EXTENSIONS = new Set(['.jpg', '.jpeg', '.png', '.webp', '.heic', '.heif', '.bmp']);
const feishuAiCoachLogFilePath = path.resolve(rootDir, FEISHU_AI_COACH_LOG_FILE);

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
const chatOwnerCache = new Map();
const senderNameAliases = parseSenderNameAliases(FEISHU_SENDER_NAME_ALIASES);
const appointmentReminderTestChatIds = parseDelimitedSet(APPOINTMENT_REMINDER_TEST_CHAT_IDS);
const appointmentReminderImageKeys = new Set();
const senderNameLookupWarnings = new Set();
let volcengineTosClient = null;
let feishuMinutesTokenCache = null;
let feishuTenantTokenCache = null;
let githubSyncQueue = Promise.resolve();
const processingConcurrency = Math.max(1, parseInteger(PROCESSING_CONCURRENCY, 1));
const processingQueue = [];
const activeProcessingTasks = new Map();
const processingTaskMessageIds = new Set();
const recentlyCompletedProcessing = new Map();
const processedMessageHistory = new Map();
const processingQueueStatePath = path.join(rootDir, 'data', 'processing-queue.json');
const processedMessagesStatePath = path.join(rootDir, 'data', 'processed-messages.json');
const processingCompletedDedupWindowMs = Math.max(
  0,
  parseInteger(PROCESSING_DEDUP_COMPLETED_WINDOW_MS, 6 * 60 * 60 * 1000)
);
const processingCompletedHistoryMaxItems = Math.max(
  100,
  parseInteger(PROCESSING_COMPLETED_HISTORY_MAX_ITEMS, 5000)
);
const processingTaskTimeoutMs = Math.max(0, parseInteger(PROCESSING_TASK_TIMEOUT_MS, 45 * 60 * 1000));
const feishuFileDownloadTimeoutMs = Math.max(10_000, parseInteger(FEISHU_FILE_DOWNLOAD_TIMEOUT_MS, 180_000));
const feishuFileDownloadMaxAttempts = Math.max(1, parseInteger(FEISHU_FILE_DOWNLOAD_MAX_ATTEMPTS, 3));
const feishuFileDownloadRangeBlockBytes = Math.max(
  1024 * 1024,
  parseInteger(FEISHU_FILE_DOWNLOAD_RANGE_BLOCK_BYTES, 8 * 1024 * 1024)
);
const feishuMinutesWebUploadBlockTimeoutMs = Math.max(
  10_000,
  parseInteger(FEISHU_MINUTES_WEB_UPLOAD_BLOCK_TIMEOUT_MS, 45_000)
);
const feishuMinutesWebUploadBlockMaxAttempts = Math.max(
  1,
  parseInteger(FEISHU_MINUTES_WEB_UPLOAD_BLOCK_MAX_ATTEMPTS, 3)
);
const gitCommandTimeoutMs = Math.max(0, parseInteger(GIT_COMMAND_TIMEOUT_MS, 300000));
const batchSelectionMaxItems = Math.max(1, parseInteger(BATCH_SELECTION_MAX_ITEMS, 20));
const batchSelectionExpiresMs = Math.max(0, parseInteger(BATCH_SELECTION_EXPIRES_MS, 24 * 60 * 60 * 1000));
const batchSelections = new Map();
const batchSelectionStatePath = path.join(rootDir, 'data', 'batch-selections.json');
const processingAutoCatchupIntervalMs = Math.max(0, parseInteger(PROCESSING_AUTO_CATCHUP_INTERVAL_MS, 60000));
const processingAutoCatchupMaxPerChat = Math.max(1, parseInteger(PROCESSING_AUTO_CATCHUP_MAX_PER_CHAT, 20));
const processingAutoCatchupStartupLookbackMs = Math.max(0, parseInteger(PROCESSING_AUTO_CATCHUP_STARTUP_LOOKBACK_MS, 0));
const knownChatsStatePath = path.join(rootDir, 'data', 'known-chats.json');
const knownChatCursors = new Map();
const autoCatchupSeenMessageIds = new Set();
let activeProcessingCount = 0;
let processingTaskSeq = 0;
let autoCatchupRunning = false;
let autoCatchupTimer = null;

const ANALYSIS_TYPE_SERVICE = 'service_conversation';
const ANALYSIS_TYPE_DAILY_REVIEW = 'daily_review';
const ANALYSIS_TYPE_MIXED = 'mixed';
const ANALYSIS_TYPE_UNKNOWN = 'unknown';

function parseJson(raw, fallback = {}) {
  if (!raw) return fallback;
  if (typeof raw === 'object') return raw;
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

function parseNumber(raw, fallback) {
  const value = Number.parseFloat(String(raw));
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

function parseDelimitedSet(raw) {
  return new Set(
    String(raw || '')
      .split(/[,\n;]/)
      .map((item) => item.trim())
      .filter(Boolean)
  );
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

function cleanPersonNamePart(value) {
  return String(value || '')
    .replace(/\.(?:aac|flac|m4a|mp3|mp4|ogg|opus|wav|webm|wma)$/i, '')
    .replace(/^[\s_-]+|[\s_-]+$/g, '')
    .trim();
}

const BEAUTICIAN_NAME_ALIASES = new Map([
  ['琴', '淑琴'],
  ['零', '淑琴'],
  ['珡', '淑琴'],
  ['淑琴', '淑琴'],
  ['可', '可可'],
  ['可可', '可可'],
  ['妃', '妃妃'],
  ['菲', '妃妃'],
  ['姣', '妃妃'],
  ['妃妃', '妃妃'],
  ['菲菲', '妃妃'],
  ['靓', '陈靓靓'],
  ['靚', '陈靓靓'],
  ['靓靓', '陈靓靓'],
  ['靚靚', '陈靓靓'],
  ['陈靓靓', '陈靓靓'],
  ['陈靚靚', '陈靓靓'],
]);
const KNOWN_APPOINTMENT_BEAUTICIAN_NAMES = new Set([...BEAUTICIAN_NAME_ALIASES.values(), '均']);

function canonicalBeauticianName(value) {
  const compact = cleanPersonNamePart(value).replace(/\s+/g, '');
  if (!compact) return '';
  return BEAUTICIAN_NAME_ALIASES.get(compact) || compact;
}

function normalizeAppointmentBeauticianGroupName(rawName, proposedName = '') {
  const raw = cleanPersonNamePart(rawName);
  const proposed = canonicalBeauticianName(proposedName || rawName);
  const rawCompact = raw.replace(/\s+/g, '');
  if (rawCompact && BEAUTICIAN_NAME_ALIASES.has(rawCompact)) {
    return {
      name: canonicalBeauticianName(rawCompact),
      rawName: raw,
      unknownBeautician: false,
    };
  }
  if (proposed && KNOWN_APPOINTMENT_BEAUTICIAN_NAMES.has(proposed)) {
    return {
      name: proposed,
      rawName: raw || proposed,
      unknownBeautician: false,
    };
  }
  const displayRaw = raw || proposed || '未识别';
  return {
    name: `表头待确认-${displayRaw.slice(0, 8)}`,
    rawName: displayRaw,
    unknownBeautician: true,
  };
}

function beauticianNameAliasCandidates(value) {
  const canonical = canonicalBeauticianName(value);
  const candidates = new Set([cleanPersonNamePart(value), canonical].filter(Boolean));
  for (const [alias, target] of BEAUTICIAN_NAME_ALIASES.entries()) {
    if (target === canonical) candidates.add(alias);
  }
  return [...candidates].sort((a, b) => b.length - a.length);
}

function looksLikePersonNamePart(value, role = 'person') {
  const text = cleanPersonNamePart(value);
  const compact = text.replace(/\s+/g, '');
  if (!compact || /^[\d._-]+$/.test(compact)) return false;
  if (role === 'customer' && /[\dA-Za-z]/.test(compact)) return false;
  if (/^(新)?录音\d*$|^音频\d*$|^语音\d*$|^文件\d*$|^文字记录\d*$|^逐字稿\d*$/i.test(compact)) {
    return false;
  }
  if (role === 'beautician') {
    if (compact.length > 8) return false;
    if (/美容|养生|健康|管理|SPA|中心|门店|花城|科技园|本源/.test(compact)) return false;
  }
  if (role === 'customer' && compact.length > 16) return false;
  return /[\u4e00-\u9fffA-Za-z]/.test(compact);
}

function normalizeChineseCustomerNamePart(value) {
  const text = cleanPersonNamePart(value);
  let compact = text.replace(/\s+/g, '');
  compact = compact.replace(/^[A-Za-z]*\d{1,6}(?:号)?(?=[\u4e00-\u9fff])/, '');
  compact = compact
    .replace(/(?:20\d{2}[年._-]?)?(?:0?[1-9]|1[0-2])[月._-](?:0?[1-9]|[12]\d|3[01])(?:日)?$/, '')
    .replace(/[-_.]+$/, '');
  if (!looksLikePersonNamePart(compact, 'customer')) return '';
  if (BEAUTICIAN_NAME_ALIASES.has(compact) || KNOWN_APPOINTMENT_BEAUTICIAN_NAMES.has(compact)) return '';
  if (/^(?:新)?录音(?:[_-]?\d+)?$|^音频(?:[_-]?\d+)?$|^语音(?:[_-]?\d+)?$|^文件(?:[_-]?\d+)?$/i.test(compact)) return '';
  if (/^(?:文字记录|智能纪要|逐字稿|录音文字稿|会议纪要)/.test(compact)) return '';
  if (/美容|美丽永恒|养生|健康|管理|SPA|中心|门店|花城|科技园|本源|会所|工作室|店$|路$|园$|城$/.test(compact)) {
    return '';
  }
  if (/^[\u4e00-\u9fff]{1,4}(?:姐|女士|先生|哥|总|姨|叔|阿姨|小姐|老师)$/.test(compact)) return compact;
  if (/^[\u4e00-\u9fff]{2,4}$/.test(compact)) return compact;
  return '';
}

function extractConcatenatedBeauticianCustomerName(value) {
  const normalized = String(value || '').replace(/[－—–]/g, '-').replace(/[。．]/g, '.');
  const withoutTrailingDate = normalized
    .replace(/[-_.\s]*(?:20\d{2}[年._-]?)?(?:0?[1-9]|1[0-2])[月._-](?:0?[1-9]|[12]\d|3[01])(?:日)?\s*$/, '')
    .trim();
  const [leadingNameChunk] = withoutTrailingDate.split(/[-_.]/);
  const compact = cleanPersonNamePart(leadingNameChunk).replace(/\s+/g, '');
  if (!compact || /[\dA-Za-z]/.test(compact)) return null;

  const aliases = [...BEAUTICIAN_NAME_ALIASES.entries()]
    .sort((a, b) => b[0].length - a[0].length);
  for (const [alias, beauticianName] of aliases) {
    if (!compact.startsWith(alias) || compact === alias) continue;
    const customerName = normalizeChineseCustomerNamePart(compact.slice(alias.length));
    if (!customerName) continue;
    return {
      beauticianName,
      customerName,
    };
  }
  return null;
}

function looksLikeStandaloneCustomerNamePart(value) {
  return Boolean(normalizeChineseCustomerNamePart(value));
}

function parseDateFromRecordingName(value, fallbackDate = null) {
  const text = String(value || '');
  const currentYear = Number(new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
  }).format(fallbackDate || new Date()));

  const candidates = [
    /(?:^|[^\d])(?<year>20\d{2})[年._-]?(?<month>0?[1-9]|1[0-2])[月._-]?(?<day>0?[1-9]|[12]\d|3[01])(?:日)?(?:[^\d]|$)/,
    /(?:^|[^\d])(?<shortYear>\d{2})[年._-](?<month>0?[1-9]|1[0-2])[月._-](?<day>0?[1-9]|[12]\d|3[01])(?:日)?(?:[^\d]|$)/,
    /(?:^|[^\d])(?<month>0?[1-9]|1[0-2])[月._-](?<day>0?[1-9]|[12]\d|3[01])(?:日)?(?:[^\d]|$)/,
  ];

  for (const pattern of candidates) {
    const match = text.match(pattern);
    if (!match?.groups) continue;
    const shortYear = match.groups.shortYear ? Number(match.groups.shortYear) : 0;
    const year = Number(match.groups.year || (shortYear ? 2000 + shortYear : currentYear));
    const month = Number(match.groups.month);
    const day = Number(match.groups.day);
    const parsed = new Date(year, month - 1, day);
    if (parsed.getFullYear() === year && parsed.getMonth() === month - 1 && parsed.getDate() === day) {
      return parsed;
    }
  }
  return null;
}

function extractRecordingNameMetadata(originalStem, fallbackDate = null) {
  const stem = String(originalStem || '').trim();
  const normalized = stem.replace(/[－—–]/g, '-').replace(/[。．]/g, '.');
  const parsedDate = parseDateFromRecordingName(normalized, fallbackDate);
  const concatenatedName = extractConcatenatedBeauticianCustomerName(normalized);
  if (concatenatedName) {
    return {
      ...concatenatedName,
      date: parsedDate,
      source: 'recording_name',
    };
  }
  const datedSingleCustomerName = normalizeChineseCustomerNamePart(normalized);
  if (datedSingleCustomerName) {
    return {
      beauticianName: '',
      customerName: datedSingleCustomerName,
      date: parsedDate,
      source: 'recording_name_single_customer',
    };
  }
  const dashIndex = normalized.indexOf('-');
  const underscoreIndex = normalized.indexOf('_');
  const dotIndex = normalized.indexOf('.');
  const nameSeparatorIndex = underscoreIndex > 0
    ? underscoreIndex
    : dotIndex > 0 && (dashIndex < 0 || dotIndex < dashIndex)
      ? dotIndex
      : -1;

  if (nameSeparatorIndex <= 0) {
    const dashParts = normalized.split('-').map(cleanPersonNamePart).filter(Boolean);
    if (dashParts.length >= 2) {
      const [beauticianName, customerCandidate] = dashParts;
      const customerName = normalizeChineseCustomerNamePart(customerCandidate);
      if (
        looksLikePersonNamePart(beauticianName, 'beautician')
        && customerName
      ) {
        return {
          beauticianName: canonicalBeauticianName(beauticianName),
          customerName,
          date: parsedDate,
          source: 'recording_name',
        };
      }
    }
    const singleCustomerName = normalizeChineseCustomerNamePart(normalized);
    return {
      beauticianName: '',
      customerName: singleCustomerName,
      date: parsedDate,
      source: singleCustomerName ? 'recording_name_single_customer' : '',
    };
  }

  const beforeSeparator = cleanPersonNamePart(normalized.slice(0, nameSeparatorIndex));
  const afterSeparator = normalized.slice(nameSeparatorIndex + 1);
  const [customerCandidate] = afterSeparator.split(/[-_.]/);
  const beauticianName = cleanPersonNamePart(beforeSeparator);
  const customerName = normalizeChineseCustomerNamePart(customerCandidate);
  if (
    !looksLikePersonNamePart(beauticianName, 'beautician')
    || !looksLikePersonNamePart(customerName, 'customer')
  ) {
    return {
      beauticianName: '',
      customerName: '',
      date: parsedDate,
      source: '',
    };
  }

  return {
    beauticianName: canonicalBeauticianName(beauticianName),
    customerName,
    date: parsedDate,
    source: 'recording_name',
  };
}

function escapeRegExpText(value) {
  return String(value || '').replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function removeKnownRecordingNamePrefix(originalStem, beauticianName, customerName) {
  const stem = String(originalStem || '').trim();
  const beautician = canonicalBeauticianName(beauticianName);
  const customer = cleanPersonNamePart(customerName);
  if (!stem || !beautician || !customer) return stem;
  const normalizedStem = cleanPersonNamePart(stem);
  if (normalizedStem === beautician || normalizedStem === customer) return '';

  for (const candidate of beauticianNameAliasCandidates(beauticianName)) {
    const prefix = new RegExp(
      `^${escapeRegExpText(candidate)}[\\s._-]*${escapeRegExpText(customer)}(?=(?:\\d{1,2}[月._-]\\d{1,2}|[\\s._-]+|$))`,
      'i'
    );
    const nextStem = stem.replace(prefix, '').replace(/^[\s._-]+/, '').trim();
    if (nextStem !== stem) return nextStem;
  }
  return stem;
}

function stripLeadingFileTimestamp(stem) {
  return String(stem || '')
    .trim()
    .replace(/^20\d{2}[-_.]\d{1,2}[-_.]\d{1,2}[-_.]\d{1,2}[-_.]\d{1,2}[-_.]\d{1,2}[-_.\s]+/, '')
    .trim();
}

function resolveRecordingNameMetadata(originalStem, fallbackDate = null, audioPath = null) {
  const candidates = [];
  const addCandidate = (value) => {
    const text = String(value || '').trim();
    if (text && !candidates.includes(text)) candidates.push(text);
  };

  addCandidate(originalStem);
  addCandidate(stripLeadingFileTimestamp(originalStem));
  if (audioPath) {
    const audioStem = stemOf(path.basename(audioPath), '');
    addCandidate(audioStem);
    addCandidate(stripLeadingFileTimestamp(audioStem));
  }

  let fallbackMeta = null;
  for (const candidate of candidates) {
    const meta = extractRecordingNameMetadata(candidate, fallbackDate);
    const withCandidate = { ...meta, matchedStem: candidate };
    if (!fallbackMeta || (!fallbackMeta.date && meta.date)) fallbackMeta = withCandidate;
    if (meta.source === 'recording_name') return withCandidate;
  }

  return fallbackMeta || {
    beauticianName: '',
    customerName: '',
    date: fallbackDate,
    source: '',
    matchedStem: String(originalStem || ''),
  };
}

function inferSingleCustomerNameFromRecordingStem(originalStem) {
  const directName = normalizeChineseCustomerNamePart(stripLeadingFileTimestamp(originalStem));
  return directName || '';
}

function buildCustomerServiceFileBase(date, beauticianName, customerName, originalStem, suffix) {
  const canonicalBeautician = canonicalBeauticianName(beauticianName);
  const beautician = safeNamePart(canonicalBeautician, '美容师未识别');
  const customer = safeNamePart(customerName, '客户名未知');
  const remainingStem = removeKnownRecordingNamePrefix(originalStem, canonicalBeautician || beauticianName, customerName);
  const parts = [formatFileTimestamp(date), beautician, customer];
  if (remainingStem) parts.push(safeNamePart(remainingStem, '录音'));
  parts.push(suffix);
  return safeNamePart(parts.join('-'), suffix);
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

function hasSupportedImageExtension(fileName) {
  const ext = path.extname(fileName).toLowerCase();
  return LOCAL_IMAGE_EXTENSIONS.has(ext);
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

function buildImageDownloadName(messageId, messageType, content) {
  const rawName = content.file_name || content.name || content.title;
  if (rawName && hasSupportedImageExtension(rawName)) return sanitizeFileName(rawName);
  const ext = String(content.image_key || '').toLowerCase().includes('png') ? '.png' : '.jpg';
  return sanitizeFileName(`${messageId}${ext}`);
}

function findFirstImageKeyInMessageContent(value) {
  if (!value) return '';
  if (typeof value !== 'object') return '';
  if (Array.isArray(value)) {
    for (const item of value) {
      const imageKey = findFirstImageKeyInMessageContent(item);
      if (imageKey) return imageKey;
    }
    return '';
  }
  if ((value.tag === 'img' || value.type === 'img' || value.tag === 'image') && (value.image_key || value.imageKey)) {
    return value.image_key || value.imageKey;
  }
  for (const child of Object.values(value)) {
    const imageKey = findFirstImageKeyInMessageContent(child);
    if (imageKey) return imageKey;
  }
  return '';
}

function localizedSenderName(sender = {}) {
  const names = sender.sender_i18n_names || sender.i18n_names || sender.name_i18n || {};
  return names.zh_cn || names.zh_CN || names['zh-CN'] || names.en_us || names.en_US || names['en-US'] || '';
}

function getMessage(data) {
  const event = data?.event || data;
  return event?.message || null;
}

function getSender(data) {
  const event = data?.event || data;
  const sender = event?.sender || {};
  const senderId = sender.sender_id || {};
  const eventName = localizedSenderName(sender) || sender.name || sender.sender_name || '';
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
    name: localizedSenderName(sender) || sender.sender_name || sender.name || fallbackName,
    hasRealName: isUsableSenderName(localizedSenderName(sender) || sender.sender_name || sender.name, fallbackId),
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

async function getChatOwnerSender(message) {
  const chatId = chatIdOf(message);
  if (!chatId) return null;
  if (chatOwnerCache.has(chatId)) return chatOwnerCache.get(chatId);

  try {
    const resp = await client.im.v1.chat.get({
      path: { chat_id: chatId },
    });
    const ownerId = resp?.data?.owner_id || resp?.data?.ownerId || resp?.data?.owner?.owner_id || '';
    if (!ownerId) return null;

    const owner = {
      id: ownerId,
      idType: 'open_id',
      name: '群主',
      hasRealName: false,
    };
    const chatMemberName = await getSenderNameFromChatMember(message, owner);
    const resolvedOwner = chatMemberName
      ? { ...owner, name: chatMemberName, hasRealName: true }
      : owner;
    chatOwnerCache.set(chatId, resolvedOwner);
    return resolvedOwner;
  } catch (error) {
    const payload = error?.response?.data;
    const code = payload?.code || error?.code || 'unknown';
    const warnKey = `chat-owner:${chatId}:${code}`;
    if (!senderNameLookupWarnings.has(warnKey)) {
      senderNameLookupWarnings.add(warnKey);
      console.warn('无法读取群主信息，失败提示将不 @ 录音发送人。', payload || error?.message || error);
    }
    return null;
  }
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

function isFeishuOpenId(value) {
  return /^ou_[A-Za-z0-9_-]{8,}$/.test(String(value || ''));
}

function canonicalSenderAliasName(value) {
  return canonicalBeauticianName(value) || normalizeEntityName(value);
}

function mentionSenderFromAlias(beauticianName) {
  const targetName = canonicalSenderAliasName(beauticianName);
  if (!targetName) return null;
  for (const [key, aliasName] of senderNameAliases.entries()) {
    if (!isFeishuOpenId(key)) continue;
    if (canonicalSenderAliasName(aliasName) !== targetName) continue;
    return {
      id: key,
      idType: 'open_id',
      name: targetName,
      hasRealName: true,
    };
  }
  return null;
}

async function findMentionSenderInLogs(beauticianName) {
  const targetName = canonicalSenderAliasName(beauticianName);
  if (!targetName) return null;

  let raw = '';
  try {
    raw = await readFile(feishuAiCoachLogFilePath, 'utf8');
  } catch (error) {
    if (error?.code !== 'ENOENT') {
      console.warn(`读取机器人日志用于反查 @ 对象失败：${error.message || error}`);
    }
    return null;
  }

  const tail = raw.length > 3_000_000 ? raw.slice(raw.length - 3_000_000) : raw;
  const matches = [...tail.matchAll(/发送人：([^()\n\r]+?)\s*\((ou_[A-Za-z0-9_-]{8,})\)/g)];
  for (const match of matches.reverse()) {
    const rawName = match[1].trim();
    const aliasName = senderNameAliases.get(rawName) || rawName;
    if (canonicalSenderAliasName(aliasName) !== targetName) continue;
    return {
      id: match[2],
      idType: 'open_id',
      name: targetName,
      hasRealName: true,
    };
  }
  return null;
}

async function resolveBeauticianMentionSender(beauticianName) {
  const canonicalName = canonicalBeauticianName(beauticianName);
  if (!canonicalName) return null;
  return mentionSenderFromAlias(canonicalName) || await findMentionSenderInLogs(canonicalName);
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

function messageTypeOf(message) {
  return message?.message_type || message?.messageType || message?.msg_type || '';
}

function rawMessageContentOf(message) {
  const raw = message?.content ?? message?.body?.content ?? '';
  return typeof raw === 'string' ? raw : JSON.stringify(raw || {});
}

function messageContentOf(message, fallback = {}) {
  const raw = message?.content ?? message?.body?.content;
  return parseJson(raw, fallback);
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
  const content = messageContentOf(message, {});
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

function isAnalysisOnlyProcessCommand(text) {
  const normalized = String(text || '')
    .replace(/<at\b[^>]*>.*?<\/at>/g, '')
    .replace(/\s+/g, '')
    .toLowerCase();
  return ['重新分析', '重新总结', '只分析', '仅分析', '只重新分析', '只重新总结']
    .some((keyword) => normalized.includes(keyword));
}

function normalizeAnalysisType(type) {
  const key = String(type || '').trim().toLowerCase().replace(/[\s-]+/g, '_');
  if (!key) return '';
  if ([
    ANALYSIS_TYPE_SERVICE,
    'service',
    'customer_service',
    'beauty_service',
    'beautician_service',
    '服务录音',
    '客户录音',
    '服务客户录音',
    '美容服务',
  ].includes(key)) {
    return ANALYSIS_TYPE_SERVICE;
  }
  if ([
    ANALYSIS_TYPE_DAILY_REVIEW,
    'daily',
    'review',
    'daily_summary',
    'day_review',
    '晚总结',
    '日总结',
    '当日复盘',
    '当日复盘总结',
    '复盘总结',
  ].includes(key)) {
    return ANALYSIS_TYPE_DAILY_REVIEW;
  }
  if (key === ANALYSIS_TYPE_MIXED || key === '混合' || key === 'mixed_recording') return ANALYSIS_TYPE_MIXED;
  if (key === ANALYSIS_TYPE_UNKNOWN || key === '无法判断' || key === 'unknown_recording') return ANALYSIS_TYPE_UNKNOWN;
  return '';
}

function formatAnalysisTypeLabel(type) {
  const normalized = normalizeAnalysisType(type);
  if (normalized === ANALYSIS_TYPE_DAILY_REVIEW) return '晚总结录音';
  if (normalized === ANALYSIS_TYPE_SERVICE) return '服务客户录音';
  if (normalized === ANALYSIS_TYPE_MIXED) return '混合录音';
  return '未知类型录音';
}

function parseManualAnalysisTypeOverride(text) {
  const normalized = String(cleanCommandText(text) || '')
    .replace(/\s+/g, '')
    .toLowerCase();
  if (!normalized) return '';

  if (/(按|用|作为|当成|走)?(晚总结|日总结|当日复盘|每日复盘|复盘总结|晚复盘|工作复盘)(录音|文稿|文字记录|逐字稿|处理|分析)?/.test(normalized)) {
    return ANALYSIS_TYPE_DAILY_REVIEW;
  }
  if (/(按|用|作为|当成|走)?(服务录音|客户录音|服务客户|客户交谈|美容服务|服务分析)(录音|文稿|文字记录|逐字稿|处理|分析)?/.test(normalized)) {
    return ANALYSIS_TYPE_SERVICE;
  }
  return '';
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
  const analysisTypeOverride = parseManualAnalysisTypeOverride(text);

  if (/(开始|执行|处理|跑|提交)/.test(normalized) && /(清单|选中|选择|指定|待处理)/.test(normalized)) {
    return { action: 'start', force: isForceProcessCommand(text), analysisTypeOverride };
  }
  if (/(移出|删除|去掉|取消选中|不处理)/.test(normalized) && /(批量|清单|选择|选中|待处理|这条)/.test(normalized)) {
    return { action: 'remove' };
  }
  if (/(加入|添加|选中|选择|标记|放入)/.test(normalized) && /(批量|清单|待处理|这条|指定)/.test(normalized)) {
    return { action: 'add', analysisTypeOverride };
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

function messageMentionsAiCoach(message, rawText = '') {
  const content = messageContentOf(message, {});
  const directText = String(rawText || content.text || '');
  if (/<at\b[^>]*>[^<]*(?:ai\s*coach|ai\s*教练|AI\s*Coach|AI\s*教练)[^<]*<\/at>/i.test(directText)) {
    return true;
  }

  const mentionLists = [
    content.mentions,
    content.mention,
    content.at_infos,
    content.atInfos,
    message?.mentions,
    message?.mention,
  ].filter(Array.isArray);

  return mentionLists.flat().some((mention) => {
    const label = [
      mention?.name,
      mention?.text,
      mention?.display_name,
      mention?.displayName,
      mention?.tenant_key,
      mention?.key,
    ].filter(Boolean).join(' ');
    return /ai\s*coach|ai\s*教练/i.test(label);
  });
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
    analysisTypeOverride: parseManualAnalysisTypeOverride(text),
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
    analysisTypeOverride: parseManualAnalysisTypeOverride(text),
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
          message_type: messageTypeOf(message),
          chat_id: chatIdOf(message),
          parent_id: message?.parent_id,
          root_id: message?.root_id,
          content: messageContentOf(message, {}),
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
    const analysisTypeText = entry.analysisTypeOverride
      ? `（${formatAnalysisTypeLabel(entry.analysisTypeOverride)}）`
      : '';
    return `${index + 1}. ${entry.sender?.name || '未知'} - ${entry.label || processableMessageLabel(entry.message, entry.kind)}${analysisTypeText}`;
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

function processingAutoCatchupEnabled() {
  return parseBoolean(PROCESSING_AUTO_CATCHUP_ENABLED, true) && processingAutoCatchupIntervalMs > 0;
}

async function persistKnownChats() {
  try {
    await mkdir(path.dirname(knownChatsStatePath), { recursive: true });
    const chatIds = [...knownChatCursors.keys()].sort();
    await writeFile(
      knownChatsStatePath,
      `${JSON.stringify({ updatedAt: new Date().toISOString(), chatIds }, null, 2)}\n`,
      'utf8'
    );
  } catch (error) {
    console.error('保存自动补漏群聊列表失败：', error);
  }
}

async function restoreKnownChats() {
  const cursor = Date.now() - processingAutoCatchupStartupLookbackMs;
  try {
    const raw = await readFile(knownChatsStatePath, 'utf8');
    const state = parseJson(raw, {});
    const chatIds = Array.isArray(state.chatIds)
      ? state.chatIds
      : Object.keys(state.chats || {});
    for (const chatId of chatIds) {
      if (!chatId) continue;
      knownChatCursors.set(String(chatId), cursor);
    }
    if (knownChatCursors.size) {
      console.log(`已恢复自动补漏群聊 ${knownChatCursors.size} 个。`);
    }
  } catch (error) {
    if (error?.code !== 'ENOENT') {
      console.error('恢复自动补漏群聊列表失败：', error);
    }
  }
}

function rememberChatForAutoCatchup(message) {
  const chatId = chatIdOf(message);
  if (!chatId) return;
  if (!knownChatCursors.has(chatId)) {
    knownChatCursors.set(chatId, Date.now());
    void persistKnownChats();
    console.log(`自动补漏已记录群聊：${chatId}`);
  }
}

async function findProcessableMessagesInChatWindow(chatId, startMs, endMs, limit = processingAutoCatchupMaxPerChat) {
  const startTime = Math.floor(startMs / 1000);
  const endTime = Math.floor(endMs / 1000);
  if (!chatId || endTime <= startTime) return [];

  const results = [];
  const seenIds = new Set();
  let pageToken = '';

  for (let page = 0; page < 5 && results.length < limit; page += 1) {
    const params = {
      container_id_type: 'chat',
      container_id: chatId,
      start_time: String(startTime),
      end_time: String(endTime),
      sort_type: 'ByCreateTimeAsc',
      page_size: 50,
      with_sender_name: true,
      ...(pageToken ? { page_token: pageToken } : {}),
    };
    const resp = await client.im.v1.message.list({ params });
    const items = resp?.data?.items || [];

    for (const item of items) {
      const candidate = normalizeFetchedMessage(item);
      if (!candidate?.message_id || seenIds.has(candidate.message_id)) continue;
      seenIds.add(candidate.message_id);
      if (seenMessageIds.has(candidate.message_id)) continue;
      if (autoCatchupSeenMessageIds.has(candidate.message_id)) continue;
      if (processingBlockReason(candidate.message_id)) continue;

      const kind = processableMessageKind(candidate);
      if (!kind) continue;

      const candidateSender = await resolveSenderName(senderFromMessageItem(item), candidate);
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
  }

  return results;
}

async function scanKnownChatsForMissedProcessableMessages() {
  if (!processingAutoCatchupEnabled() || autoCatchupRunning || !knownChatCursors.size) return;
  autoCatchupRunning = true;
  try {
    const now = Date.now();
    for (const [chatId, cursorMs] of [...knownChatCursors.entries()]) {
      const startMs = Math.max(0, Number(cursorMs) || now);
      if (now - startMs < 1000) continue;

      let matches = [];
      try {
        matches = await findProcessableMessagesInChatWindow(
          chatId,
          startMs,
          now,
          processingAutoCatchupMaxPerChat
        );
      } catch (error) {
        console.warn(`自动补漏扫描群聊失败：${chatId}`, error?.response?.data || error?.message || error);
        continue;
      }

      knownChatCursors.set(chatId, now);
      if (!matches.length) continue;

      console.log(`自动补漏扫描命中 ${matches.length} 条可处理消息，chat_id=${chatId}`);
      for (const item of matches) {
        autoCatchupSeenMessageIds.add(item.message.message_id);
        const result = await enqueueProcessableMessage(item.message, item.sender, item.kind, {
          sendInitialReply: true,
          replyOnSkip: false,
        });
        seenMessageIds.add(item.message.message_id);
        if (result?.skipped) {
          console.log(`自动补漏跳过：${item.message.message_id}，reason=${result.reason}`);
        } else {
          console.log(`自动补漏已入队：${item.message.message_id}，类型=${item.kind}，发送人=${item.sender?.name || '未知'}`);
        }
      }
    }
  } finally {
    autoCatchupRunning = false;
  }
}

function startProcessingAutoCatchup() {
  if (!processingAutoCatchupEnabled()) return;
  if (autoCatchupTimer) return;
  autoCatchupTimer = setInterval(() => {
    scanKnownChatsForMissedProcessableMessages().catch((error) => {
      console.error('自动补漏扫描失败：', error);
    });
  }, processingAutoCatchupIntervalMs);
  autoCatchupTimer.unref?.();
  console.log(
    `自动补漏扫描：启用，每 ${formatDurationMs(processingAutoCatchupIntervalMs)} 扫描 ${knownChatCursors.size} 个群聊，单群最多 ${processingAutoCatchupMaxPerChat} 条`
  );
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
  const messageType = messageTypeOf(message);
  const content = messageContentOf(message);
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

function getAppointmentImageAttachment(message) {
  const messageType = messageTypeOf(message);
  const content = messageContentOf(message, {});

  if (messageType === 'image') {
    const imageKey = content.image_key || content.imageKey;
    if (!imageKey) return null;
    return {
      fileKey: imageKey,
      resourceType: 'image',
      fileName: buildImageDownloadName(message.message_id, messageType, content),
    };
  }

  if (messageType === 'file') {
    const fileKey = content.file_key || content.fileKey;
    const fileName = content.file_name || content.name || buildImageDownloadName(message.message_id, messageType, content);
    if (!fileKey || !hasSupportedImageExtension(fileName)) return null;
    return {
      fileKey,
      resourceType: 'file',
      fileName: sanitizeFileName(fileName),
    };
  }

  if (messageType === 'post') {
    const imageKey = findFirstImageKeyInMessageContent(content);
    if (!imageKey) return null;
    return {
      fileKey: imageKey,
      resourceType: 'image',
      fileName: buildImageDownloadName(message.message_id, messageType, { ...content, image_key: imageKey }),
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

async function sendTextToChat(chatId, text, sender = null) {
  if (!chatId) throw new Error('CHAT_ID_MISSING');
  const parts = splitMessage(text);
  const mention = atUser(sender);

  for (let index = 0; index < parts.length; index += 1) {
    const prefix = parts.length > 1 ? `逐字稿 ${index + 1}/${parts.length}\n\n` : '';
    const mentionPrefix = mention ? `${mention} ` : '';
    await client.im.v1.message.create({
      params: { receive_id_type: 'chat_id' },
      data: {
        receive_id: chatId,
        msg_type: 'text',
        content: JSON.stringify({ text: `${mentionPrefix}${prefix}${parts[index]}` }),
      },
    });
  }
}

async function replyTextOrSendToChat(message, text, sender = null) {
  try {
    await replyText(message.message_id, text, sender);
  } catch (error) {
    if (!isFeishuMessageWithdrawnError(error)) throw error;
    const chatId = chatIdOf(message);
    console.warn(`原消息已撤回，改为直接发送文本到群：${message.message_id} -> ${chatId || 'no-chat'}`);
    await sendTextToChat(chatId, text, sender);
  }
}

function feishuErrorPayload(error) {
  return error?.response?.data || error?.data || null;
}

function isFeishuMessageWithdrawnError(error) {
  return Number(feishuErrorPayload(error)?.code) === 230011;
}

function summarizeHttpError(error) {
  const payload = error?.response?.data;
  if (payload && typeof payload === 'object' && typeof payload.pipe !== 'function') {
    return JSON.stringify(payload).slice(0, 500);
  }
  const code = error?.code ? `${error.code}: ` : '';
  return `${code}${error?.message || String(error)}`.slice(0, 500);
}

async function getFeishuTenantAccessToken() {
  if (feishuTenantTokenCache?.accessToken && Date.now() < feishuTenantTokenCache.expiresAt) {
    return feishuTenantTokenCache.accessToken;
  }

  const resp = await axios.post(
    feishuOpenApiUrl('/open-apis/auth/v3/tenant_access_token/internal'),
    {
      app_id: FEISHU_APP_ID,
      app_secret: FEISHU_APP_SECRET,
    },
    {
      timeout: 15_000,
      validateStatus: () => true,
    }
  );
  const data = resp.data || {};
  if (resp.status < 200 || resp.status >= 300 || Number(data.code || 0) !== 0 || !data.tenant_access_token) {
    throw new Error(`飞书 tenant_access_token 获取失败：HTTP ${resp.status} ${JSON.stringify(data).slice(0, 500)}`);
  }

  const expireSeconds = parseInteger(data.expire, 7200);
  feishuTenantTokenCache = {
    accessToken: data.tenant_access_token,
    expiresAt: Date.now() + Math.max(60, expireSeconds - 300) * 1000,
  };
  return feishuTenantTokenCache.accessToken;
}

function expectedMessageResourceSize(message) {
  const content = messageContentOf(message, {});
  const size = Number(
    content.size
      || content.file_size
      || content.fileSize
      || content.file_size_bytes
      || 0
  );
  return Number.isFinite(size) && size > 0 ? size : 0;
}

async function downloadMessageResourceHttp(message, attachment, filePath, attempt) {
  const token = await getFeishuTenantAccessToken();
  const tmpPath = `${filePath}.download-${process.pid}-${Date.now()}-${attempt}.tmp`;
  const url = feishuOpenApiUrl(
    `/open-apis/im/v1/messages/${encodeURIComponent(message.message_id)}/resources/${encodeURIComponent(attachment.fileKey)}`
  );

  try {
    const resp = await axios.get(url, {
      params: { type: attachment.resourceType },
      headers: { Authorization: `Bearer ${token}` },
      responseType: 'stream',
      timeout: feishuFileDownloadTimeoutMs,
      maxContentLength: Infinity,
      maxBodyLength: Infinity,
    });

    await pipeline(resp.data, createWriteStream(tmpPath));

    const expectedSize = expectedMessageResourceSize(message);
    if (expectedSize > 0) {
      const tmpStat = await stat(tmpPath);
      if (tmpStat.size !== expectedSize) {
        throw new Error(`下载文件大小不完整：${tmpStat.size}/${expectedSize}`);
      }
    }

    await rename(tmpPath, filePath);
  } catch (error) {
    await unlink(tmpPath).catch(() => {});
    throw error;
  }
}

function parseHttpContentRange(value) {
  const match = String(value || '').match(/^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/i);
  if (!match) return null;
  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = match[3] === '*' ? 0 : Number(match[3]);
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || end < start) return null;
  if (total && (!Number.isSafeInteger(total) || total <= end)) return null;
  return { start, end, total };
}

async function streamPreview(stream, maxBytes = 1000) {
  const chunks = [];
  let total = 0;
  try {
    for await (const chunk of stream) {
      const body = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      chunks.push(body);
      total += body.length;
      if (total >= maxBytes) break;
    }
  } catch {
    return '';
  }
  return Buffer.concat(chunks).subarray(0, maxBytes).toString('utf8');
}

function shouldTryMessageResourceRangeDownload(error) {
  const status = Number(error?.response?.status || error?.httpStatus || 0);
  return status === 400 || status === 413;
}

async function downloadMessageResourceHttpRange(message, attachment, filePath, attempt) {
  const token = await getFeishuTenantAccessToken();
  const tmpPath = `${filePath}.range-download-${process.pid}-${Date.now()}-${attempt}.tmp`;
  const url = feishuOpenApiUrl(
    `/open-apis/im/v1/messages/${encodeURIComponent(message.message_id)}/resources/${encodeURIComponent(attachment.fileKey)}`
  );
  let offset = 0;
  let totalSize = 0;
  let part = 0;

  try {
    await unlink(tmpPath).catch(() => {});
    while (true) {
      const end = offset + feishuFileDownloadRangeBlockBytes - 1;
      part += 1;
      const rangeHeader = `bytes=${offset}-${end}`;
      const partTmpPath = `${tmpPath}.part-${part}.tmp`;
      let partResult = null;
      for (let partAttempt = 1; partAttempt <= feishuFileDownloadMaxAttempts; partAttempt += 1) {
        try {
          await unlink(partTmpPath).catch(() => {});
          const resp = await axios.get(url, {
            params: { type: attachment.resourceType },
            headers: {
              Authorization: `Bearer ${token}`,
              Range: rangeHeader,
            },
            responseType: 'stream',
            timeout: feishuFileDownloadTimeoutMs,
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            validateStatus: () => true,
          });

          if (resp.status < 200 || resp.status >= 300) {
            const preview = await streamPreview(resp.data);
            throw new Error(`HTTP ${resp.status} ${preview.slice(0, 500)}`);
          }

          if (resp.status === 200 && offset === 0) {
            await pipeline(resp.data, createWriteStream(partTmpPath, { flags: 'w' }));
            partResult = { status: 200, range: null };
            break;
          }

          if (resp.status !== 206) {
            await streamPreview(resp.data);
            throw new Error(`HTTP ${resp.status}，飞书没有返回分片内容。`);
          }

          const range = parseHttpContentRange(resp.headers['content-range']);
          if (!range || range.start !== offset) {
            await streamPreview(resp.data);
            throw new Error(`飞书分片范围异常：请求 ${rangeHeader}，返回 ${resp.headers['content-range'] || '无 Content-Range'}`);
          }

          await pipeline(resp.data, createWriteStream(partTmpPath, { flags: 'w' }));
          partResult = { status: 206, range };
          break;
        } catch (error) {
          await unlink(partTmpPath).catch(() => {});
          if (partAttempt >= feishuFileDownloadMaxAttempts) throw error;
          console.warn(
            `飞书文件分片 ${part} 下载失败，重试当前片 ${partAttempt}/${feishuFileDownloadMaxAttempts}：${summarizeHttpError(error)}`
          );
          await sleep(Math.min(20_000, partAttempt * 2_000));
        }
      }

      if (partResult?.status === 200 && offset === 0) {
        await rename(partTmpPath, tmpPath);
        totalSize = (await stat(tmpPath)).size;
        break;
      }

      const range = partResult?.range;
      if (!range) throw new Error(`飞书分片下载没有返回范围信息：${rangeHeader}`);
      totalSize = range.total || totalSize;
      await pipeline(createReadStream(partTmpPath), createWriteStream(tmpPath, { flags: offset === 0 ? 'w' : 'a' }));
      await unlink(partTmpPath).catch(() => {});
      offset = range.end + 1;
      console.log(`飞书文件分片下载完成：${part}，${totalSize ? `${Math.min(offset, totalSize)}/${totalSize}` : offset} bytes`);

      if (totalSize > 0 && offset >= totalSize) break;
      if (part > 2000) {
        throw new Error('飞书文件分片下载超过 2000 片，已停止。');
      }
    }

    const tmpStat = await stat(tmpPath);
    const expectedSize = expectedMessageResourceSize(message) || totalSize;
    if (expectedSize > 0 && tmpStat.size !== expectedSize) {
      throw new Error(`分片下载文件大小不完整：${tmpStat.size}/${expectedSize}`);
    }

    await rename(tmpPath, filePath);
  } catch (error) {
    await unlink(tmpPath).catch(() => {});
    throw error;
  }
}

async function downloadMessageResource(message, attachment, sender) {
  await mkdir(downloadsDir, { recursive: true });
  const recordingNameMeta = extractRecordingNameMetadata(stemOf(attachment.fileName), messageDate(message));
  const senderName = safeNamePart(recordingNameMeta.beauticianName || sender?.name);
  const timestamp = formatFileTimestamp(messageDate(message));
  const attachmentStem = stemOf(attachment.fileName);
  const attachmentStartsWithSender = new RegExp(`^${escapeRegExpText(senderName)}[\\s._-]+`, 'i').test(attachmentStem);
  const fileName = attachmentStartsWithSender
    ? `${timestamp}-${attachment.fileName}`
    : `${timestamp}-${senderName}-${attachment.fileName}`;
  const filePath = path.join(downloadsDir, sanitizeFileName(fileName));

  try {
    const existingStat = await stat(filePath);
    if (existingStat.size > 0) {
      console.log(`复用已下载录音文件：${filePath}，大小 ${existingStat.size} bytes`);
      return filePath;
    }
  } catch {
    // Continue to download when the target file does not exist yet.
  }

  for (let attempt = 1; attempt <= feishuFileDownloadMaxAttempts; attempt += 1) {
    try {
      await downloadMessageResourceHttp(message, attachment, filePath, attempt);
      return filePath;
    } catch (error) {
      const detail = summarizeHttpError(error);
      if (shouldTryMessageResourceRangeDownload(error)) {
        console.warn(
          `飞书文件全量下载受限：${message.message_id}，第 ${attempt}/${feishuFileDownloadMaxAttempts} 次，改用分片下载，${detail}`
        );
        try {
          await downloadMessageResourceHttpRange(message, attachment, filePath, attempt);
          return filePath;
        } catch (rangeError) {
          const rangeDetail = summarizeHttpError(rangeError);
          console.warn(
            `飞书文件分片下载失败：${message.message_id}，第 ${attempt}/${feishuFileDownloadMaxAttempts} 次，${rangeDetail}`
          );
          if (attempt >= feishuFileDownloadMaxAttempts) {
            throw new Error(`飞书文件分片下载失败，已重试 ${feishuFileDownloadMaxAttempts} 次：${rangeDetail}`);
          }
          await sleep(Math.min(30_000, attempt * 3_000));
          continue;
        }
      }
      console.warn(
        `飞书文件下载失败：${message.message_id}，第 ${attempt}/${feishuFileDownloadMaxAttempts} 次，${detail}`
      );
      if (attempt >= feishuFileDownloadMaxAttempts) {
        throw new Error(`飞书文件下载失败，已重试 ${feishuFileDownloadMaxAttempts} 次：${detail}`);
      }
      await sleep(Math.min(30_000, attempt * 3_000));
    }
  }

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
    child.stdin.on('error', (error) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      child.kill('SIGTERM');
      reject(new Error(`${label}输入失败：${error?.message || error}`));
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
    child.stdin.on('error', (error) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      child.kill('SIGTERM');
      reject(new Error(`${label}输入失败：${error?.message || error}`));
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

    try {
      if (options.input) {
        child.stdin.write(options.input);
      }
      child.stdin.end();
    } catch (error) {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      child.kill('SIGTERM');
      reject(new Error(`${label}输入失败：${error?.message || error}`));
    }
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
      for (let attempt = 1; attempt <= feishuMinutesWebUploadBlockMaxAttempts; attempt += 1) {
        try {
          resp = await axios.post(url.href, body, {
            headers: {
              ...feishuMinutesWebHeaders(),
              'content-type': 'application/octet-stream',
            },
            timeout: feishuMinutesWebUploadBlockTimeoutMs,
            maxBodyLength: Infinity,
            maxContentLength: Infinity,
            signal: options.signal,
            validateStatus: () => true,
          });
          if (resp.status < 200 || resp.status >= 300 || (resp.data && Number(resp.data.code || 0) !== 0)) {
            throw new Error(`HTTP ${resp.status} ${JSON.stringify(resp.data).slice(0, 500)}`);
          }
          break;
        } catch (error) {
          if (options.signal?.aborted && typeof options.createAbortError === 'function') {
            throw options.createAbortError();
          }
          if (attempt >= feishuMinutesWebUploadBlockMaxAttempts) {
            throw new Error(`飞书妙记网页上传分片 ${seq + 1}/${blockNum} 失败：${summarizeHttpError(error)}`);
          }
          console.warn(
            `飞书妙记网页上传分片 ${seq + 1}/${blockNum} 失败，重试 ${attempt}/${feishuMinutesWebUploadBlockMaxAttempts}：${summarizeHttpError(error)}`
          );
          await sleep(Math.min(20_000, attempt * 2_000));
        }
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
  const content = messageContentOf(message, {});
  const rawContent = rawMessageContentOf(message);
  const rawValues = [
    rawContent,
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
  const content = messageContentOf(message, {});
  const rawContent = rawMessageContentOf(message);
  const rawValues = [
    rawContent,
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

async function resumeExistingFeishuMinutesUpload(filePath, outputDir, messageId, fileStat, options = {}) {
  const uploadPath = path.join(outputDir, 'feishu_minutes_web_upload.json');
  const savedUpload = parseJson(await readFileIfExists(uploadPath, 'utf8'), null);
  const minuteToken = String(savedUpload?.minute_token || savedUpload?.object_token || '').trim();
  if (!minuteToken || Number(savedUpload?.file_size || 0) !== Number(fileStat.size || 0)) return null;

  const token = await getFeishuMinutesUserAccessToken();
  console.log(`消息 ${messageId} 复用已上传的飞书妙记：${minuteToken}，跳过重复上传。`);
  const detail = await pollFeishuMinuteArtifacts(minuteToken, token, messageId, options);
  await writeFile(path.join(outputDir, 'feishu_minutes_artifacts.json'), JSON.stringify(detail, null, 2), 'utf8');

  const transcriptText = String(detail.artifacts?.transcript || '').trim();
  if (!transcriptText) return null;
  const segments = parseFeishuTranscriptSegments(transcriptText);
  const rawPayload = {
    created_at: new Date().toISOString(),
    engine: 'feishu minutes resumed upload',
    input_file: filePath,
    minute_upload: savedUpload,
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

async function transcribeAudioFeishuMinutes(filePath, messageId, options = {}) {
  requireFeishuMinutesConfig();
  const taskContext = options.taskContext;
  const outputDir = path.join(transcriptsDir, messageId);
  await mkdir(outputDir, { recursive: true });

  throwIfProcessingTaskExpired(taskContext, 'feishu_minutes_prepare');
  const token = await getFeishuMinutesUserAccessToken();
  const fileStat = await stat(filePath);
  const resumed = await resumeExistingFeishuMinutesUpload(filePath, outputDir, messageId, fileStat, { taskContext });
  if (resumed) return resumed;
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

function getShanghaiDateParts(date = new Date()) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: 'numeric',
    day: 'numeric',
  }).formatToParts(date);
  const get = (type) => parts.find((part) => part.type === type)?.value || '';
  return {
    year: get('year'),
    month: get('month'),
    day: get('day'),
  };
}

function formatChineseDateTime(date = new Date()) {
  const dateParts = getShanghaiDateParts(date);
  const timeParts = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai',
    hour: 'numeric',
    minute: '2-digit',
    hour12: true,
  }).formatToParts(date);
  const get = (type) => timeParts.find((part) => part.type === type)?.value || '';
  return `${dateParts.year}年${dateParts.month}月${dateParts.day}日 ${get('dayPeriod')} ${get('hour')}:${get('minute')}`;
}

function formatChineseDate(date = new Date()) {
  const parts = getShanghaiDateParts(date);
  return `${parts.year}年${parts.month}月${parts.day}日`;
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

function createRawMaterialArchivePromise({
  audioPath,
  transcriptPath,
  audioDate,
  senderName,
  originalStem,
}) {
  return archiveRawMaterial(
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
}

function serviceAnalysisEnabled() {
  return parseBoolean(AI_ANALYSIS_ENABLED, true);
}

function experimentsDailyDir(date, analysisProfile = analysisProfileForType()) {
  const profile = analysisProfile || analysisProfileForType();
  return path.join(
    SERVICE_ANALYSIS_EXPERIMENTS_DIR,
    `${formatCompactDate(date)}${profile.dailyDirSuffix}`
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

function customerProfileV3Enabled() {
  return parseBoolean(CUSTOMER_PROFILE_V3_ENABLED, true) && serviceAnalysisEnabled();
}

function xiaomianAoEnabled() {
  return parseBoolean(XIAOMIAN_AO_ENABLED, true);
}

function recordingTypeDetectionEnabled() {
  return parseBoolean(RECORDING_TYPE_DETECTION_ENABLED, true);
}

function analysisProfileForType(type = ANALYSIS_TYPE_SERVICE) {
  const normalized = normalizeAnalysisType(type);
  if (normalized === ANALYSIS_TYPE_DAILY_REVIEW) {
    return {
      type: ANALYSIS_TYPE_DAILY_REVIEW,
      label: '晚总结录音',
      promptPath: DAILY_REVIEW_PROMPT_PATH,
      dailyDirSuffix: DAILY_REVIEW_DAILY_DIR_SUFFIX,
      reportFileSuffix: DAILY_REVIEW_REPORT_FILE_SUFFIX,
      outputDirName: 'daily_review',
      filePrefix: 'daily_review',
      materialLabel: '当日复盘总结报告',
    };
  }

  return {
    type: ANALYSIS_TYPE_SERVICE,
    label: '服务客户录音',
    promptPath: SERVICE_ANALYSIS_PROMPT_PATH,
    dailyDirSuffix: SERVICE_ANALYSIS_DAILY_DIR_SUFFIX,
    reportFileSuffix: SERVICE_ANALYSIS_REPORT_FILE_SUFFIX,
    outputDirName: 'service_analysis',
    filePrefix: 'service_analysis',
    materialLabel: '美容师服务分析报告',
  };
}

function keywordOccurrences(text, keyword) {
  const source = String(text || '');
  const target = String(keyword || '');
  if (!source || !target) return 0;
  let count = 0;
  let index = 0;
  while (index >= 0) {
    index = source.indexOf(target, index);
    if (index < 0) break;
    count += 1;
    index += Math.max(1, target.length);
  }
  return count;
}

function scoreRecordingTypeKeywords(text, weightedKeywords) {
  const compact = String(text || '').replace(/\s+/g, '');
  let score = 0;
  const evidence = [];
  for (const item of weightedKeywords) {
    const keyword = item.keyword || item;
    const weight = Number(item.weight || 1);
    const occurrences = keywordOccurrences(compact, keyword);
    if (!occurrences) continue;
    score += Math.min(occurrences, 3) * weight;
    evidence.push(keyword);
  }
  return {
    score,
    evidence: evidence.slice(0, 12),
  };
}

function classifyRecordingTypeByRules(transcriptText) {
  const dailyKeywords = [
    { keyword: '三客五项', weight: 6 },
    { keyword: '晚总结', weight: 6 },
    { keyword: '日总结', weight: 5 },
    { keyword: '当日复盘', weight: 6 },
    { keyword: '今日目标', weight: 5 },
    { keyword: '今天目标', weight: 5 },
    { keyword: '明日目标', weight: 4 },
    { keyword: '明天目标', weight: 4 },
    { keyword: '业绩目标', weight: 4 },
    { keyword: '目标达成', weight: 4 },
    { keyword: '邀约', weight: 3 },
    { keyword: '沉睡客', weight: 4 },
    { keyword: '铺垫', weight: 3 },
    { keyword: '上卡', weight: 3 },
    { keyword: '成交', weight: 2 },
    { keyword: '充值', weight: 2 },
    { keyword: '人次', weight: 3 },
    { keyword: '项次', weight: 3 },
    { keyword: '明天安排', weight: 4 },
    { keyword: '明日安排', weight: 4 },
    { keyword: '今天做得好的', weight: 4 },
    { keyword: '需要提升', weight: 3 },
    { keyword: '复盘', weight: 2 },
  ];
  const serviceKeywords = [
    { keyword: '力度可以', weight: 5 },
    { keyword: '力度', weight: 2 },
    { keyword: '酸痛', weight: 3 },
    { keyword: '舒服', weight: 2 },
    { keyword: '趴着', weight: 4 },
    { keyword: '平躺', weight: 4 },
    { keyword: '侧躺', weight: 4 },
    { keyword: '换衣服', weight: 5 },
    { keyword: '洗脸', weight: 3 },
    { keyword: '敷膜', weight: 4 },
    { keyword: '照灯', weight: 3 },
    { keyword: '肩颈', weight: 3 },
    { keyword: '腰背', weight: 3 },
    { keyword: '给你做', weight: 4 },
    { keyword: '给您做', weight: 4 },
    { keyword: '下次过来', weight: 4 },
    { keyword: '下次来', weight: 3 },
    { keyword: '反预约', weight: 5 },
    { keyword: '项目', weight: 2 },
    { keyword: '护理', weight: 2 },
    { keyword: '水温', weight: 4 },
    { keyword: '贵重物品', weight: 5 },
  ];

  const daily = scoreRecordingTypeKeywords(transcriptText, dailyKeywords);
  const service = scoreRecordingTypeKeywords(transcriptText, serviceKeywords);
  const total = daily.score + service.score;
  if (!total) {
    return {
      type: ANALYSIS_TYPE_UNKNOWN,
      confidence: 0.2,
      source: 'rules',
      scores: { daily_review: daily.score, service_conversation: service.score },
      evidence: { daily_review: daily.evidence, service_conversation: service.evidence },
      reason: '未命中足够明显的录音类型特征词。',
    };
  }

  const dailyDominant = daily.score > service.score;
  const dominant = dailyDominant ? daily : service;
  const other = dailyDominant ? service : daily;
  const gap = dominant.score - other.score;
  if (daily.score >= 7 && service.score >= 7 && gap <= 3) {
    return {
      type: ANALYSIS_TYPE_MIXED,
      confidence: 0.62,
      source: 'rules',
      scores: { daily_review: daily.score, service_conversation: service.score },
      evidence: { daily_review: daily.evidence, service_conversation: service.evidence },
      reason: '同时命中晚总结和服务客户录音特征，规则无法稳定二选一。',
    };
  }

  const type = dailyDominant ? ANALYSIS_TYPE_DAILY_REVIEW : ANALYSIS_TYPE_SERVICE;
  const confidence = Math.min(
    0.98,
    0.52 + (gap / Math.max(total, 1)) * 0.38 + Math.min(dominant.score, 20) * 0.004
  );
  return {
    type,
    confidence: Number(confidence.toFixed(2)),
    source: 'rules',
    scores: { daily_review: daily.score, service_conversation: service.score },
    evidence: { daily_review: daily.evidence, service_conversation: service.evidence },
    reason: `${formatAnalysisTypeLabel(type)}特征更明显。`,
  };
}

function normalizeRecordingTypeAiResult(json) {
  const type = normalizeAnalysisType(json?.type || json?.recording_type || json?.analysis_type)
    || ANALYSIS_TYPE_UNKNOWN;
  const confidence = Math.min(Math.max(parseNumber(json?.confidence, 0), 0), 1);
  const signals = Array.isArray(json?.signals) ? json.signals.map((item) => String(item)).filter(Boolean).slice(0, 10) : [];
  return {
    type,
    confidence,
    source: 'codex',
    reason: String(json?.reason || '').trim(),
    signals,
  };
}

function buildRecordingTypeDetectionInput(promptText, transcriptText, meta, ruleResult) {
  return [
    '请根据下面的「录音类型识别 Prompt」判断逐字稿应该使用哪类分析模板。',
    '',
    '只输出 JSON，不要输出 Markdown 代码围栏。',
    'JSON 格式：',
    '{"type":"service_conversation|daily_review|mixed|unknown","confidence":0.0,"reason":"一句话原因","signals":["关键证据1","关键证据2"]}',
    '',
    '元信息：',
    `- 发送人：${meta.senderName}`,
    `- 录音/文字记录：${meta.originalStem}`,
    `- 录音时间：${formatChineseDateTime(meta.date)}`,
    '',
    '规则初判：',
    JSON.stringify(ruleResult, null, 2),
    '',
    '--- 录音类型识别 Prompt ---',
    promptText,
    '',
    '--- 逐字稿片段 ---',
    transcriptText,
  ].join('\n');
}

async function saveRecordingTypeDecision(messageId, decision) {
  const outputDir = path.join(transcriptsDir, messageId, 'recording_type');
  await mkdir(outputDir, { recursive: true });
  await writeFile(
    path.join(outputDir, 'recording_type.json'),
    `${JSON.stringify(decision, null, 2)}\n`,
    'utf8'
  );
}

async function detectRecordingTypeWithAi(transcriptText, meta, ruleResult, options = {}) {
  const taskContext = options.taskContext;
  const outputDir = path.join(transcriptsDir, meta.messageId, 'recording_type');
  const promptText = await readFile(RECORDING_TYPE_PROMPT_PATH, 'utf8');
  const maxChars = Math.max(4000, parseInteger(RECORDING_TYPE_MAX_TRANSCRIPT_CHARS, 24000));
  const input = buildRecordingTypeDetectionInput(
    promptText,
    truncateText(transcriptText, maxChars),
    meta,
    ruleResult
  );
  console.log(`录音类型 AI 识别开始：${meta.messageId}`);
  const result = await runCodexTextTask(
    input,
    outputDir,
    'codex_recording_type',
    'codex-recording-type',
    {
      timeoutMs: timeoutForProcessingStep(RECORDING_TYPE_TIMEOUT_MS, taskContext, 'recording_type_codex'),
      reasoningEffort: 'low',
      createTimeoutError: taskContext?.timeoutMs
        ? () => createProcessingTaskTimeoutError(taskContext, 'recording_type_codex')
        : undefined,
    }
  );
  throwIfProcessingTaskExpired(taskContext, 'recording_type_codex');
  const json = extractJsonFromAiOutput(result.text, '录音类型 Codex 输出');
  return normalizeRecordingTypeAiResult(json);
}

async function detectRecordingType(transcriptPath, date, senderName, originalStem, messageId, options = {}) {
  const override = normalizeAnalysisType(options.analysisTypeOverride);
  if (override === ANALYSIS_TYPE_SERVICE || override === ANALYSIS_TYPE_DAILY_REVIEW) {
    const decision = {
      type: override,
      confidence: 1,
      source: 'manual',
      reason: '用户在处理指令中指定了录音类型。',
    };
    await saveRecordingTypeDecision(messageId, decision);
    return decision;
  }

  const transcriptText = await readFileIfExists(transcriptPath, 'utf8');
  const ruleResult = classifyRecordingTypeByRules(transcriptText);
  const ruleThreshold = Math.min(Math.max(parseNumber(RECORDING_TYPE_RULE_CONFIDENCE_THRESHOLD, 0.88), 0.5), 1);

  if (!recordingTypeDetectionEnabled()) {
    const decision = {
      type: ANALYSIS_TYPE_SERVICE,
      confidence: 1,
      source: 'disabled',
      reason: '录音类型识别未启用，按默认服务客户录音处理。',
      ruleResult,
    };
    await saveRecordingTypeDecision(messageId, decision);
    return decision;
  }

  if (
    [ANALYSIS_TYPE_SERVICE, ANALYSIS_TYPE_DAILY_REVIEW].includes(ruleResult.type)
    && ruleResult.confidence >= ruleThreshold
  ) {
    await saveRecordingTypeDecision(messageId, ruleResult);
    return ruleResult;
  }

  let aiResult = null;
  try {
    aiResult = await detectRecordingTypeWithAi(
      transcriptText,
      { date, senderName, originalStem, messageId },
      ruleResult,
      { taskContext: options.taskContext }
    );
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    console.error('录音类型 AI 识别失败，改用规则结果：', error);
  }

  const aiThreshold = Math.min(Math.max(parseNumber(RECORDING_TYPE_AI_CONFIDENCE_THRESHOLD, 0.75), 0.5), 1);
  if (
    aiResult
    && [ANALYSIS_TYPE_SERVICE, ANALYSIS_TYPE_DAILY_REVIEW].includes(aiResult.type)
    && aiResult.confidence >= aiThreshold
  ) {
    const decision = { ...aiResult, ruleResult };
    await saveRecordingTypeDecision(messageId, decision);
    return decision;
  }

  if (
    !aiResult
    && [ANALYSIS_TYPE_SERVICE, ANALYSIS_TYPE_DAILY_REVIEW].includes(ruleResult.type)
    && ruleResult.confidence >= 0.68
  ) {
    const decision = {
      ...ruleResult,
      source: 'rules_fallback',
      reason: `${ruleResult.reason} AI 识别不可用，按规则结果继续处理。`,
    };
    await saveRecordingTypeDecision(messageId, decision);
    return decision;
  }

  const decision = {
    type: ANALYSIS_TYPE_UNKNOWN,
    confidence: aiResult?.confidence || ruleResult.confidence || 0,
    source: aiResult ? 'combined' : 'rules',
    reason: aiResult?.reason || ruleResult.reason || '无法稳定判断录音类型。',
    ruleResult,
    aiResult,
  };
  await saveRecordingTypeDecision(messageId, decision);
  return decision;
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

function canonicalCustomerProfileName(raw) {
  const normalized = normalizeEntityName(raw);
  return new Map([
    ['98卡张女士', '张女士'],
    ['98张女士', '张女士'],
  ]).get(normalized) || normalized;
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

function buildServiceAnalysisFileBase(
  date,
  senderName,
  originalStem,
  analysisProfile = analysisProfileForType(),
  meta = {}
) {
  const profile = analysisProfile || analysisProfileForType();
  if (profile.type === ANALYSIS_TYPE_SERVICE) {
    return buildCustomerServiceFileBase(
      date,
      meta.beauticianName || senderName,
      meta.customerName,
      originalStem,
      profile.reportFileSuffix
    );
  }
  return safeNamePart(
    `${formatFileTimestamp(date)}-${senderName}-${originalStem}-${profile.reportFileSuffix}`,
    profile.reportFileSuffix
  );
}

function escapeHtmlText(text) {
  return String(text || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function buildAnalysisReportTitle(analysisProfile, meta = {}) {
  const profile = analysisProfile || analysisProfileForType();
  const parts = [profile.materialLabel];
  const isServiceReport = profile.type === ANALYSIS_TYPE_SERVICE;
  const beauticianName = meta.beauticianName || (isServiceReport ? '美容师未识别' : '');
  const customerName = meta.customerName || (isServiceReport ? '客户名未知' : '');
  if (beauticianName) parts.push(`美容师：${beauticianName}`);
  if (customerName) parts.push(`客户：${customerName}`);
  parts.push(`日期：${formatChineseDate(meta.titleDate || meta.date || new Date())}`);
  return parts.join('｜');
}

function applyAnalysisReportTitle(html, title) {
  const escapedTitle = escapeHtmlText(title);
  let output = String(html || '');
  if (!title || !output.trim()) return output;

  if (/<title\b[^>]*>[\s\S]*?<\/title>/i.test(output)) {
    output = output.replace(/<title\b([^>]*)>[\s\S]*?<\/title>/i, `<title$1>${escapedTitle}</title>`);
  } else if (/<head\b[^>]*>/i.test(output)) {
    output = output.replace(/<head\b[^>]*>/i, (match) => `${match}\n  <title>${escapedTitle}</title>`);
  }

  if (/<h1\b[^>]*>[\s\S]*?<\/h1>/i.test(output)) {
    output = output.replace(/<h1\b([^>]*)>[\s\S]*?<\/h1>/i, `<h1$1>${escapedTitle}</h1>`);
  } else if (/<body\b[^>]*>/i.test(output)) {
    output = output.replace(/<body\b[^>]*>/i, (match) => `${match}\n  <h1>${escapedTitle}</h1>`);
  }

  return output;
}

function buildServiceAnalysisPrompt(promptText, transcriptText, meta, analysisProfile = analysisProfileForType()) {
  const profile = analysisProfile || analysisProfileForType();
  const reportTitle = meta.reportTitle || buildAnalysisReportTitle(profile, meta);
  return [
    '请严格根据下面的「分析 Prompt」和「逐字稿」生成完整 HTML 报告。',
    '',
    '输出要求：',
    '- 只输出 HTML 源码。',
    '- 不要输出 Markdown 代码围栏。',
    '- 不要输出解释、前言或后记。',
    '- HTML 需要可直接保存为 .html 并在浏览器打开。',
    `- HTML 的 <title> 和页面主标题 <h1> 必须使用：${reportTitle}`,
    '',
    '报告元信息：',
    `- 报告标题：${reportTitle}`,
    `- 分析类型：${profile.label}`,
    `- 发送人：${meta.senderName}`,
    `- 美容师：${meta.beauticianName || meta.senderName || '未知'}`,
    `- 客户：${meta.customerName || '客户名未知'}`,
    `- 录音文件：${meta.originalStem}`,
    `- 录音时间：${formatChineseDateTime(meta.date)}`,
    `- 标题日期：${formatChineseDate(meta.titleDate || meta.date)}`,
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

async function buildServiceAnalysisInput(transcriptPath, outputDir, date, senderName, originalStem, filePrefix, analysisProfile = analysisProfileForType(), metaOverrides = {}) {
  const profile = analysisProfile || analysisProfileForType();
  const promptText = await readFile(profile.promptPath, 'utf8');
  const transcriptText = await readFile(transcriptPath, 'utf8');
  const input = buildServiceAnalysisPrompt(promptText, transcriptText, {
    date,
    senderName,
    originalStem,
    ...metaOverrides,
  }, profile);
  await writeFile(path.join(outputDir, `${filePrefix}_${profile.filePrefix}_prompt.txt`), input, 'utf8');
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
  const analysisProfile = options.analysisProfile || analysisProfileForType();
  const metaOverrides = options.meta || {};
  const input = await buildServiceAnalysisInput(
    transcriptPath,
    outputDir,
    date,
    senderName,
    originalStem,
    'codex',
    analysisProfile,
    metaOverrides
  );
  const codexOutputPath = path.join(outputDir, `codex_${analysisProfile.filePrefix}_output.html`);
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
    `codex-${analysisProfile.filePrefix}`,
    {
      cwd: BL71_REPO_DIR,
      input,
      timeoutMs: timeoutForProcessingStep(CODEX_TIMEOUT_MS, taskContext, `${analysisProfile.filePrefix}_codex`),
      createTimeoutError: taskContext?.timeoutMs
        ? () => createProcessingTaskTimeoutError(taskContext, `${analysisProfile.filePrefix}_codex`)
        : undefined,
    }
  );
  throwIfProcessingTaskExpired(taskContext, `${analysisProfile.filePrefix}_codex`);

  if (result.stdout.trim()) {
    await writeFile(path.join(outputDir, `codex_${analysisProfile.filePrefix}_stdout.txt`), result.stdout, 'utf8');
  }
  if (result.stderr.trim()) {
    await writeFile(path.join(outputDir, `codex_${analysisProfile.filePrefix}_stderr.txt`), result.stderr, 'utf8');
  }

  const output = await readFile(codexOutputPath, 'utf8').catch(() => result.stdout);
  return extractHtmlFromAnalysisOutput(output, 'Codex');
}

async function runWorkBuddyHtmlAnalysis(transcriptPath, outputDir, date, senderName, originalStem, options = {}) {
  const taskContext = options.taskContext;
  const analysisProfile = options.analysisProfile || analysisProfileForType();
  const metaOverrides = options.meta || {};
  const input = await buildServiceAnalysisInput(
    transcriptPath,
    outputDir,
    date,
    senderName,
    originalStem,
    'workbuddy',
    analysisProfile,
    metaOverrides
  );
  const workbuddyOutputPath = path.join(outputDir, `workbuddy_${analysisProfile.filePrefix}_output.txt`);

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
    `workbuddy-${analysisProfile.filePrefix}`,
    {
      cwd: BL71_REPO_DIR,
      input,
      timeoutMs: timeoutForProcessingStep(WORKBUDDY_TIMEOUT_MS, taskContext, `${analysisProfile.filePrefix}_workbuddy`),
      createTimeoutError: taskContext?.timeoutMs
        ? () => createProcessingTaskTimeoutError(taskContext, `${analysisProfile.filePrefix}_workbuddy`)
        : undefined,
    }
  );
  throwIfProcessingTaskExpired(taskContext, `${analysisProfile.filePrefix}_workbuddy`);

  if (result.stderr.trim()) {
    await writeFile(path.join(outputDir, `workbuddy_${analysisProfile.filePrefix}_stderr.txt`), result.stderr, 'utf8');
  }
  await writeFile(workbuddyOutputPath, result.stdout, 'utf8');
  return extractHtmlFromAnalysisOutput(result.stdout, 'WorkBuddy');
}

async function runServiceAnalysisHtml(transcriptPath, outputDir, date, senderName, originalStem, options = {}) {
  const taskContext = options.taskContext;
  const analysisProfile = options.analysisProfile || analysisProfileForType();
  const meta = options.meta || {};
  const provider = serviceAnalysisProvider();
  const startedAt = Date.now();
  console.log(`${analysisProfile.materialLabel}开始：provider=${provider}`);
  let html;
  if (provider === 'codex') {
    html = await runCodexHtmlAnalysis(transcriptPath, outputDir, date, senderName, originalStem, { taskContext, analysisProfile, meta });
  } else if (provider === 'workbuddy') {
    html = await runWorkBuddyHtmlAnalysis(transcriptPath, outputDir, date, senderName, originalStem, { taskContext, analysisProfile, meta });
  } else {
    throw new Error(`SERVICE_ANALYSIS_PROVIDER_INVALID:${SERVICE_ANALYSIS_PROVIDER}`);
  }
  console.log(`${analysisProfile.materialLabel}完成：provider=${provider}，耗时 ${formatDuration((Date.now() - startedAt) / 1000)}`);
  return html;
}

async function screenshotHtml(htmlPath, screenshotPath, options = {}) {
  const taskContext = options.taskContext;
  throwIfProcessingTaskExpired(taskContext, 'analysis_screenshot');
  const compact = options.compact === true;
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
      let viewportHeight = 1200;
      if (compact) {
        viewportHeight = await page.evaluate(() => {
          const body = document.body;
          const html = document.documentElement;
          return Math.ceil(Math.max(
            body?.scrollHeight || 0,
            body?.offsetHeight || 0,
            html?.clientHeight || 0,
            html?.scrollHeight || 0,
            html?.offsetHeight || 0
          ));
        });
        viewportHeight = Math.min(Math.max(viewportHeight + 4, 320), 1800);
      }
      await page.setViewportSize({ width: attempt.width, height: viewportHeight });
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

async function syncExperimentsToGithub(copiedPaths, date, senderName, originalStem, analysisProfile = analysisProfileForType()) {
  const profile = analysisProfile || analysisProfileForType();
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

  const commitMessage = `添加 ${formatCompactDate(date)} ${senderName} ${originalStem} ${profile.materialLabel}`;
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
    analysisTypeOverride: task.analysisTypeOverride || '',
    analysisOnly: task.analysisOnly === true,
    force: task.force === true,
    createdAt: task.createdAt,
    attempts: task.attempts || 0,
  };
}

function processingCompletedHistoryEnabled() {
  return parseBoolean(PROCESSING_COMPLETED_HISTORY_ENABLED, true);
}

function processedMessageHistoryTime(entry) {
  const ms = Date.parse(entry?.completedAt || '');
  return Number.isFinite(ms) ? ms : 0;
}

function pruneProcessedMessageHistory() {
  if (processedMessageHistory.size <= processingCompletedHistoryMaxItems) return;
  const entries = [...processedMessageHistory.entries()].sort(
    (left, right) => processedMessageHistoryTime(right[1]) - processedMessageHistoryTime(left[1])
  );
  processedMessageHistory.clear();
  for (const [messageId, entry] of entries.slice(0, processingCompletedHistoryMaxItems)) {
    processedMessageHistory.set(messageId, entry);
  }
}

function isProcessedMessageRecorded(messageId) {
  return Boolean(messageId && processedMessageHistory.has(messageId));
}

async function persistProcessedMessageHistory() {
  if (!processingCompletedHistoryEnabled()) return;
  try {
    pruneProcessedMessageHistory();
    await mkdir(path.dirname(processedMessagesStatePath), { recursive: true });
    const messages = {};
    for (const [messageId, entry] of processedMessageHistory.entries()) {
      messages[messageId] = entry;
    }
    await writeFile(
      processedMessagesStatePath,
      `${JSON.stringify({ updatedAt: new Date().toISOString(), messages }, null, 2)}\n`,
      'utf8'
    );
  } catch (error) {
    console.error('保存已处理消息账本失败：', error);
  }
}

async function hasCompletedLocalAnalysisArtifact(messageId) {
  if (!messageId) return false;
  const outputDir = path.join(transcriptsDir, messageId);
  let children = [];
  try {
    children = await readdir(outputDir, { withFileTypes: true });
  } catch {
    return false;
  }

  for (const child of children) {
    if (!child.isDirectory() || !['service_analysis', 'daily_review'].includes(child.name)) continue;
    let artifacts = [];
    try {
      artifacts = await readdir(path.join(outputDir, child.name), { withFileTypes: true });
    } catch {
      continue;
    }
    const hasFinalHtml = artifacts.some(
      (artifact) => artifact.isFile()
        && artifact.name.endsWith('.html')
        && !artifact.name.startsWith('codex_')
        && !artifact.name.startsWith('workbuddy_')
    );
    const hasFinalScreenshot = artifacts.some(
      (artifact) => artifact.isFile() && artifact.name.endsWith('.jpg')
    );
    if (hasFinalHtml && hasFinalScreenshot) return true;
  }

  return false;
}

async function inferProcessedMessagesFromTranscripts() {
  let inferredCount = 0;
  try {
    const entries = await readdir(transcriptsDir, { withFileTypes: true });
    for (const entry of entries) {
      if (!entry.isDirectory() || !entry.name.startsWith('om_')) continue;
      if (processedMessageHistory.has(entry.name)) continue;

      const outputDir = path.join(transcriptsDir, entry.name);
      if (!await hasCompletedLocalAnalysisArtifact(entry.name)) continue;

      let completedAt = new Date().toISOString();
      try {
        const info = await stat(outputDir);
        completedAt = new Date(info.mtimeMs).toISOString();
      } catch {
        // Keep the current timestamp if the local artifact directory cannot be stat'ed.
      }

      processedMessageHistory.set(entry.name, {
        completedAt,
        source: 'local_artifacts',
      });
      inferredCount += 1;
    }
  } catch (error) {
    if (error?.code !== 'ENOENT') {
      console.error('从本地转写产物补录已处理消息失败：', error);
    }
  }
  return inferredCount;
}

async function restoreProcessedMessageHistory() {
  if (!processingCompletedHistoryEnabled()) {
    console.log('已处理消息账本：未启用');
    return;
  }

  let loadedCount = 0;
  try {
    const raw = await readFile(processedMessagesStatePath, 'utf8');
    const state = parseJson(raw, {});
    const messages = state?.messages && typeof state.messages === 'object' ? state.messages : {};
    for (const [messageId, entry] of Object.entries(messages)) {
      if (!messageId) continue;
      processedMessageHistory.set(messageId, {
        ...(entry && typeof entry === 'object' ? entry : {}),
        completedAt: entry?.completedAt || new Date().toISOString(),
      });
      loadedCount += 1;
    }
  } catch (error) {
    if (error?.code !== 'ENOENT') {
      console.error('恢复已处理消息账本失败：', error);
    }
  }

  const inferredCount = await inferProcessedMessagesFromTranscripts();
  pruneProcessedMessageHistory();
  for (const [messageId, entry] of processedMessageHistory.entries()) {
    recentlyCompletedProcessing.set(messageId, processedMessageHistoryTime(entry) || Date.now());
  }

  if (loadedCount || inferredCount) {
    console.log(
      `已恢复已处理消息账本 ${processedMessageHistory.size} 条，其中从本地产物补录 ${inferredCount} 条。`
    );
  }
  if (inferredCount) {
    await persistProcessedMessageHistory();
  }
}

async function rememberProcessedMessage(messageId, metadata = {}) {
  if (!processingCompletedHistoryEnabled() || !messageId) return;
  processedMessageHistory.set(messageId, {
    completedAt: new Date().toISOString(),
    ...metadata,
  });
  await persistProcessedMessageHistory();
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
    let restoredCount = 0;
    let skippedCompletedCount = 0;
    for (const savedTask of tasks) {
      if (!savedTask?.message?.message_id || !savedTask.kind) continue;
      const messageId = savedTask.message.message_id;
      const force = savedTask.force === true;
      if (!force && isProcessedMessageRecorded(messageId) && savedTask.analysisOnly !== true) {
        skippedCompletedCount += 1;
        continue;
      }
      if (!force && savedTask.analysisOnly !== true && await hasCompletedLocalAnalysisArtifact(messageId)) {
        skippedCompletedCount += 1;
        await rememberProcessedMessage(messageId, {
          kind: savedTask.kind,
          label: savedTask.label || processingKindLabel(savedTask.kind),
          senderName: savedTask.sender?.name || '',
          source: 'local_artifacts',
        });
        continue;
      }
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
        analysisTypeOverride: normalizeAnalysisType(savedTask.analysisTypeOverride),
        analysisOnly: savedTask.analysisOnly === true,
        force,
        createdAt: savedTask.createdAt || new Date().toISOString(),
        attempts: Number(savedTask.attempts || 0) + 1,
      };
      processingQueue.push(task);
      processingTaskMessageIds.add(messageId);
      restoredCount += 1;
    }
    if (restoredCount) {
      console.log(`已从本地队列文件恢复 ${restoredCount} 个未完成录音处理任务。`);
    }
    if (skippedCompletedCount) {
      console.log(`已跳过本地队列里 ${skippedCompletedCount} 个已完成录音处理任务。`);
    }
    if (restoredCount || skippedCompletedCount) {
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

async function markProcessingCompleted(messageId, metadata = {}) {
  if (!messageId) return;
  if (processingCompletedDedupWindowMs > 0) {
    recentlyCompletedProcessing.set(messageId, Date.now());
  }
  await rememberProcessedMessage(messageId, metadata);
}

function processingKindLabel(kind) {
  if (kind === 'feishu_minutes_share') return '飞书妙记';
  if (kind === 'transcript_document') return '文字记录';
  return '录音';
}

async function resolveProcessingFailureRecipient(task) {
  if (task?.kind !== 'audio') return task?.sender || null;

  const owner = await getChatOwnerSender(task.message);
  if (owner?.id) return owner;

  console.warn(`录音处理失败但未能获取群主，失败提示将不 @ 发送人：${task.messageId}`);
  return null;
}

async function replyQueuedProcessingFailure(task, text) {
  const recipient = await resolveProcessingFailureRecipient(task);
  await replyText(task.messageId, text, recipient);
}

async function resolveAudioFailureRecipient(sender, options = {}) {
  if (typeof options.failureRecipientProvider === 'function') {
    return await options.failureRecipientProvider();
  }
  if (Object.prototype.hasOwnProperty.call(options, 'failureRecipient')) {
    return options.failureRecipient;
  }
  return sender;
}

async function replyAudioProcessingFailure(message, text, sender, options = {}) {
  const recipient = await resolveAudioFailureRecipient(sender, options);
  await replyText(message.message_id, text, recipient);
}

function createAudioFailureAlreadyRepliedError(message = 'AUDIO_PROCESSING_FAILED_AFTER_REPLY') {
  const error = new Error(message);
  error.audioFailureAlreadyReplied = true;
  return error;
}

async function replyAudioProcessingFailureAndThrow(message, text, sender, options = {}) {
  await replyAudioProcessingFailure(message, text, sender, options);
  throw createAudioFailureAlreadyRepliedError();
}

function processingBlockReason(messageId, force = false) {
  if (force) return '';
  if (isProcessedMessageRecorded(messageId)) return 'completed';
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
    const processingOptions = {
      sendInitialReply: false,
      taskContext,
      analysisTypeOverride: task.analysisTypeOverride || '',
      analysisOnly: task.analysisOnly === true,
      failureRecipientProvider: task.kind === 'audio'
        ? () => resolveProcessingFailureRecipient(task)
        : undefined,
    };
    const taskPromise = task.kind === 'feishu_minutes_share'
      ? processFeishuMinutesShareMessage(task.message, task.sender, processingOptions)
      : task.kind === 'transcript_document'
        ? processTranscriptDocumentMessage(task.message, task.sender, processingOptions)
        : task.analysisOnly
          ? processExistingTranscriptMessage(task.message, task.sender, processingOptions)
          : processAudioMessage(task.message, task.sender, processingOptions);
    await withProcessingTaskDeadline(taskPromise, taskContext);
    console.log(`队列任务 #${task.id} 处理完成，耗时 ${formatDurationMs(Date.now() - startedAt)}。`);
    await markProcessingCompleted(task.messageId, {
      kind: task.kind,
      label: task.label || processingKindLabel(task.kind),
      senderName: task.sender?.name || '',
    });
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) {
      console.warn(
        `队列任务 #${task.id} 已超时跳过：${task.messageId}，耗时 ${formatDurationMs(Date.now() - startedAt)}，阶段 ${error.stage || '-'}。`
      );
      try {
        await replyQueuedProcessingFailure(
          task,
          `亲爱的，这条${task.label || '内容'}处理超过 ${formatDurationMs(taskContext.timeoutMs)}，我先跳过，继续处理下一条。您可以稍后引用它发送“重新处理”。`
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

    if (error?.audioFailureAlreadyReplied) {
      console.error(`队列任务 #${task.id} 处理失败，已发送失败提示：${task.messageId}`, error);
      return;
    }

    console.error(`队列任务 #${task.id} 处理失败：${task.messageId}`, error);
    try {
      await replyQueuedProcessingFailure(task, '这条消息处理失败了，我已经在本地日志里记录错误。');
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

async function enqueueProcessingTask({ message, sender, kind, force = false, analysisTypeOverride = '', analysisOnly = false }) {
  const blockReason = processingBlockReason(message.message_id, force);
  if (blockReason) {
    return { skipped: true, reason: blockReason };
  }
  if (!force && analysisOnly !== true && await hasCompletedLocalAnalysisArtifact(message.message_id)) {
    await rememberProcessedMessage(message.message_id, {
      kind,
      label: processingKindLabel(kind),
      senderName: sender?.name || '',
      source: 'local_artifacts',
    });
    return { skipped: true, reason: 'completed' };
  }

  const id = ++processingTaskSeq;
  const label = processingKindLabel(kind);
  const normalizedAnalysisTypeOverride = normalizeAnalysisType(analysisTypeOverride);
  const task = {
    id,
    kind,
    label,
    messageId: message.message_id,
    message,
    sender,
    analysisTypeOverride: normalizedAnalysisTypeOverride,
    analysisOnly: analysisOnly === true,
    force: force === true,
    createdAt: new Date().toISOString(),
    attempts: 0,
  };
  processingQueue.push(task);
  processingTaskMessageIds.add(message.message_id);
  console.log(
    `处理任务已入队 #${id}：${label} ${message.message_id}，发送人：${sender?.name || '未知'}${normalizedAnalysisTypeOverride ? `，指定类型：${formatAnalysisTypeLabel(normalizedAnalysisTypeOverride)}` : ''}，等待 ${Math.max(0, processingQueue.length - 1)}，运行中 ${activeProcessingCount}/${processingConcurrency}`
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
  if (blockReason === 'completed') {
    console.log(`跳过重复处理：${message.message_id} 已经处理完成过。`);
    if (options.replyOnSkip !== false) {
      await replyText(message.message_id, '亲爱的，这条内容已经处理完成过。如需重新生成，请引用它发送“重新处理”。', sender);
    }
    return { skipped: true, reason: blockReason };
  }

  if (options.sendInitialReply !== false) {
    const initialText = options.analysisOnly
      ? '亲爱的，已收到您的重新分析请求，我马上重新生成报告'
      : kind === 'transcript_document'
        ? '亲爱的，您的文字记录我已收到，我马上分析处理'
        : '亲爱的，您的录音我已收到，我马上分析处理';
    await replyText(message.message_id, initialText, sender);
  }
  return await enqueueProcessingTask({
    message,
    sender,
    kind,
    force: options.force === true,
    analysisTypeOverride: options.analysisTypeOverride || '',
    analysisOnly: options.analysisOnly === true,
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
    parts.push(rels.some((rel) => rel.includes('客情提醒')) ? '客情提醒' : '分析报告');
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

async function archiveServiceAnalysisArtifacts(htmlPath, screenshotPath, date, analysisProfile = analysisProfileForType()) {
  const targetDir = experimentsDailyDir(date, analysisProfile);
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
  const analysisProfile = options.analysisProfile || analysisProfileForType();
  const reportMeta = {
    date,
    senderName,
    beauticianName: options.beauticianName || senderName,
    customerName: options.customerName || '',
    titleDate: options.titleDate || date,
    originalStem,
  };
  const reportTitle = buildAnalysisReportTitle(analysisProfile, reportMeta);
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_prepare');

  const outputDir = path.join(transcriptsDir, messageId, analysisProfile.outputDirName);
  await mkdir(outputDir, { recursive: true });

  const baseName = buildServiceAnalysisFileBase(
    date,
    senderName,
    originalStem,
    analysisProfile,
    reportMeta
  );
  const htmlPath = path.join(outputDir, `${baseName}.html`);
  const screenshotPath = path.join(outputDir, `${baseName}.jpg`);

  const html = await runServiceAnalysisHtml(transcriptPath, outputDir, date, senderName, originalStem, {
    taskContext,
    analysisProfile,
    meta: {
      ...reportMeta,
      reportTitle,
    },
  });
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_write_html');
  await writeFile(htmlPath, applyAnalysisReportTitle(html, reportTitle), 'utf8');
  throwIfProcessingTaskExpired(taskContext, 'analysis_screenshot');
  const screenshot = await screenshotHtml(htmlPath, screenshotPath, { taskContext });
  throwIfProcessingTaskExpired(taskContext, 'service_analysis_archive');
  let archived = {};
  let copiedPaths = [];
  let gitResult = { committed: false, pushed: false, archiveSkipped: true };
  if (options.archive !== false) {
    archived = await archiveServiceAnalysisArtifacts(htmlPath, screenshotPath, date, analysisProfile);
    copiedPaths = [archived.copiedHtmlPath, archived.copiedScreenshotPath];
    gitResult = options.sync === false
      ? { committed: false, pushed: false, syncSkipped: true }
      : await syncExperimentsToGithub(copiedPaths, date, senderName, originalStem, analysisProfile);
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

async function buildProfileUpdateInput({
  transcriptPath,
  analysisHtmlPath,
  date,
  senderName,
  originalStem,
  beauticianName = '',
  customerName = '',
  analysisTypeLabel = '录音分析',
}) {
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
    `- 录音类型：${analysisTypeLabel}`,
    `- 发送人/归档名：${senderName}`,
    `- 美容师：${beauticianName || senderName || '未知'}`,
    `- 客户：${customerName || '客户名未知'}`,
    `- 录音/文字记录：${originalStem}`,
    `- 录音时间：${formatChineseDateTime(date)}`,
    `- 今天日期：${formatDateLabel(new Date())}`,
    '',
    '重要要求：',
    '- 只输出 JSON，不要输出 Markdown 代码围栏。',
    '- 如果不能确认客户姓名，不要新建客户画像。',
    '- 如果只能从发送人推断美容师身份，请在 confidence 写 inferred。',
    '- markdown 字段必须是完整文件内容，可以覆盖旧文件。',
    '- customer_profiles 必须输出空数组。客户画像由独立的 v3 流程根据客户既有档案和本次服务资料直接生成并发布。',
    '',
    '--- 画像更新 Prompt ---',
    promptText,
    '',
    '--- 已有画像 ---',
    profileContext,
    '',
    '--- 本次录音分析报告文本 ---',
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
    const name = normalizeEntityName(
      kind === 'beautician'
        ? canonicalBeauticianName(entry?.name)
        : entry?.name
    );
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

async function updateKnowledgeProfilesFromAnalysis({
  transcriptPath,
  analysisHtmlPath,
  date,
  senderName,
  originalStem,
  beauticianName = '',
  customerName = '',
  messageId,
  analysisTypeLabel = '录音分析',
}) {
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
    beauticianName,
    customerName,
    analysisTypeLabel,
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
  const customerResult = { updatedPaths: [], skipped: Array.isArray(json.customer_profiles) ? json.customer_profiles.map((entry) => entry?.name || '') : [] };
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

async function updateAndPublishCustomerProfileV3({
  transcriptPath,
  date,
  beauticianName = '',
  customerName = '',
  messageId,
}) {
  const normalizedCustomer = canonicalCustomerProfileName(customerName);
  if (!customerProfileV3Enabled()) {
    return { updatedPaths: [], skipped: true };
  }
  if (!isConcreteProfileName(normalizedCustomer, 'customer')) {
    console.log(`客户 v3 画像跳过：${messageId} 未确认具体客户姓名。`);
    return { updatedPaths: [], skipped: true };
  }

  const outputDir = path.join(transcriptsDir, messageId, 'customer_profile_v3');
  await mkdir(outputDir, { recursive: true });
  const args = [
    CUSTOMER_PROFILE_V3_PIPELINE_PATH,
    '--customer',
    normalizedCustomer,
    '--transcript',
    transcriptPath,
    '--date',
    date,
  ];
  const normalizedBeautician = canonicalBeauticianName(beauticianName);
  if (normalizedBeautician) args.push('--stylist', normalizedBeautician);
  if (CODEX_MODEL) args.push('--model', CODEX_MODEL);
  if (parseBoolean(CUSTOMER_PROFILE_V3_DEPLOY_ENABLED, true)) args.push('--deploy');

  console.log(`客户 v3 画像生成开始：${messageId}，客户=${normalizedCustomer}`);
  const result = await runCommand(process.execPath, args, '客户 v3 画像生成与发布', {
    cwd: BL71_REPO_DIR,
    timeoutMs: CUSTOMER_PROFILE_V3_TIMEOUT_MS,
  });
  await writeFile(path.join(outputDir, 'pipeline_stdout.txt'), result.stdout || '', 'utf8');
  await writeFile(path.join(outputDir, 'pipeline_stderr.txt'), result.stderr || '', 'utf8');
  if (result.code !== 0) {
    throw new Error(`客户 v3 画像生成与发布失败：${result.stderr || result.stdout || `退出码 ${result.code}`}`);
  }
  const profilePath = path.join(customerProfilesDir(), `${normalizedCustomer}.md`);
  console.log(`客户 v3 画像生成完成：${messageId}，客户=${normalizedCustomer}`);
  return { updatedPaths: [profilePath] };
}

function normalizeXiaomianAoCustomerName(raw) {
  return normalizeEntityName(
    String(raw || '')
      .replace(/^(?:帮我|麻烦|请|给|为|写|生成|输出|做|来|发|一份|一个|个|一下)+/g, '')
      .replace(/(?:的|客户|顾客|小棉袄|爱心贴)+$/g, '')
      .replace(/[，。,.!?！？:：；;、"'“”‘’（）()[\]【】]/g, '')
  );
}

function normalizeXiaomianAoRequestText(text) {
  return cleanCommandText(text)
    .replace(/\s+/g, ' ')
    .replace(/^[，。,.!?！？:：；;、\s]+|[，。,.!?！？:：；;、\s]+$/g, '')
    .trim();
}

function escapeRegExp(text) {
  return String(text || '').replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function stripXiaomianAoCommandWords(text, customerName) {
  let output = normalizeXiaomianAoRequestText(text);
  const customerPattern = escapeRegExp(customerName);
  const commandPatterns = [
    new RegExp(`^(?:帮我|麻烦|请|可以|能不能|能否|请帮忙)?(?:给|为)?${customerPattern}(?:写|生成|输出|做|来|发)(?:一份|一个|个|一下)?(?:的)?(?:小棉袄|爱心贴)[，。,.!?！？:：；;、\\s]*`),
    new RegExp(`^(?:帮我|麻烦|请|可以|能不能|能否|请帮忙)?(?:写|生成|输出|做|来|发)(?:一份|一个|个|一下)?${customerPattern}(?:的)?(?:小棉袄|爱心贴)[，。,.!?！？:：；;、\\s]*`),
    new RegExp(`^(?:帮我|麻烦|请|可以|能不能|能否|请帮忙)?(?:给|为)?${customerPattern}(?:的)?(?:小棉袄|爱心贴)[，。,.!?！？:：；;、\\s]*`),
  ];
  for (const pattern of commandPatterns) {
    output = output.replace(pattern, '');
  }
  return output
    .replace(new RegExp(`(?:^|[，。,.!?！？:：；;、\\s])(?:帮我|麻烦|请|可以|能不能|能否|请帮忙|写|生成|输出|做|来|发|一份|一个|个|一下|小棉袄|爱心贴)(?=$|[，。,.!?！？:：；;、\\s])`, 'g'), ' ')
    .replace(new RegExp(customerPattern, 'g'), '')
    .replace(/\s+/g, ' ')
    .replace(/^[，。,.!?！？:：；;、\s]+|[，。,.!?！？:：；;、\s]+$/g, '')
    .trim();
}

function extractXiaomianAoSupplementalContext(text, customerName) {
  const stripped = stripXiaomianAoCommandWords(text, customerName);
  if (compactSearchKey(stripped).length >= 8) return stripped;

  const raw = normalizeXiaomianAoRequestText(text);
  const commandOnly = stripXiaomianAoCommandWords(
    raw.replace(/她|他|客户|顾客|姐姐|最近|这两天|今天|昨天|需求|情况/g, ''),
    customerName
  );
  if (!commandOnly && compactSearchKey(raw).length >= 24) return raw;
  return '';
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
    if (customerName) {
      return {
        customerName,
        requestText: normalizeXiaomianAoRequestText(text),
        supplementalContext: extractXiaomianAoSupplementalContext(text, customerName),
      };
    }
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

async function buildXiaomianAoInput(customerName, sender, message, command = {}) {
  const promptText = await readFile(XIAOMIAN_AO_PROMPT_PATH, 'utf8');
  const maxContextChars = Math.max(20000, parseInteger(XIAOMIAN_AO_MAX_CONTEXT_CHARS, 100000));
  const requestText = command.requestText || normalizeXiaomianAoRequestText(messageContentOf(message)?.text || '');
  const supplementalContext = command.supplementalContext || extractXiaomianAoSupplementalContext(requestText, customerName);
  const customerProfiles = (await readProfileFiles(customerProfilesDir()))
    .filter((profile) => profileMatchesEntity(profile, customerName));
  const beauticianProfiles = sender?.name
    ? (await readProfileFiles(beauticianProfilesDir())).filter((profile) => profileMatchesEntity(profile, canonicalBeauticianName(sender.name) || sender.name))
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
    Math.floor(maxContextChars * 0.50)
  );
  const requestContext = truncateText(
    [
      `本次请求原文：${requestText || '未提供'}`,
      `美容师补充的客户近况/需求：${supplementalContext || '未提供'}`,
    ].join('\n'),
    Math.floor(maxContextChars * 0.12)
  );
  const hasSupplementalContext = compactSearchKey(supplementalContext).length >= 8;

  return {
    hasContext: Boolean(hasSupplementalContext || customerProfiles.length || relatedFiles.length),
    input: [
      '请根据下面的“小棉袄标准 Prompt”和客户相关上下文，直接为飞书群回复生成一份简短小棉袄。',
      '',
      '本次飞书请求：',
      `- 请求人：${sender?.name || '未知'}`,
      `- 客户名：${customerName}`,
      `- 请求时间：${formatChineseDateTime(messageDate(message))}`,
      '',
      '--- 本次美容师补充情况（优先级最高） ---',
      requestContext,
      '',
      '本次输出要求：',
      '- 只输出给美容师使用的小棉袄正文。',
      '- 控制在 80-160 个中文字符。',
      '- 不要输出“内部跟进”“使用到的真实细节”等分析字段。',
      '- 不要出现“录音、逐字稿、AI、分析报告、客户画像”等字样。',
      '- 如果“本次美容师补充情况”和历史画像/材料有差异，以本次补充情况为准。',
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
    requestText,
    supplementalContext,
    hasSupplementalContext,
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

async function archiveXiaomianAo(customerName, body, date, requesterName, options = {}) {
  await mkdir(XIAOMIAN_AO_OUTPUTS_DIR, { recursive: true });
  const targetDir = path.join(XIAOMIAN_AO_OUTPUTS_DIR, `${formatCompactDate(date)}小棉袄`);
  await mkdir(targetDir, { recursive: true });
  const beauticianName = safeNamePart(canonicalBeauticianName(options.beauticianName) || '美容师未识别', '美容师未识别');
  const customerFileName = safeNamePart(customerName, '客户名未知');
  const fileName = `${formatFileTimestamp(date)}-${beauticianName}-${customerFileName}-小棉袄.md`;
  const filePath = path.join(targetDir, fileName);
  const metaLines = [
    `> 生成时间：${formatChineseDateTime(date)}`,
    `> 触发人：${requesterName || '未知'}`,
    options.supplementalContext ? `> 本次补充背景：${options.supplementalContext}` : '',
  ].filter(Boolean);
  const document = [
    `# ${beauticianName} - ${customerName} 小棉袄`,
    '',
    ...metaLines,
    '',
    body.trim(),
    '',
  ].join('\n');
  await writeFile(filePath, document, 'utf8');
  return filePath;
}

async function generateXiaomianAoForCustomer(customerName, message, sender, command = {}) {
  const outputDir = path.join(transcriptsDir, message.message_id, 'xiaomian_ao');
  const context = await buildXiaomianAoInput(customerName, sender, message, command);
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
  if (context.requestText || context.supplementalContext) {
    await writeFile(
      path.join(outputDir, 'xiaomian_ao_request_context.txt'),
      [
        `本次请求原文：${context.requestText || ''}`,
        `美容师补充的客户近况/需求：${context.supplementalContext || ''}`,
        `是否使用本次补充：${context.hasSupplementalContext ? '是' : '否'}`,
      ].join('\n'),
      'utf8'
    );
  }
  const requestedBeauticianName = command.beauticianName
    || (isUsableSenderName(sender?.name, sender?.id) ? sender.name : '');
  const archivePath = await archiveXiaomianAo(customerName, body, messageDate(message), sender?.name || '', {
    beauticianName: requestedBeauticianName,
    supplementalContext: context.supplementalContext,
  });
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
    result = await generateXiaomianAoForCustomer(command.customerName, message, sender, command);
  } catch (error) {
    console.error(`生成 ${command.customerName} 小棉袄失败：`, error);
    await replyText(message.message_id, '亲爱的，小棉袄生成时遇到问题，我已在本地日志里记录错误。', sender);
    return;
  }

  if (result?.skipped && result.reason === 'no_context') {
    await replyText(
      message.message_id,
      `亲爱的，我还没找到 ${command.customerName} 的画像或相关录音/报告，也没有看到这条请求里有足够的客户近况。可以这样发：@AI Coach 帮我写一份${command.customerName}的小棉袄，她最近……`,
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

function appointmentReminderEnabled() {
  return parseBoolean(APPOINTMENT_REMINDER_ENABLED, true);
}

function isAppointmentReminderTestChat(message) {
  const chatId = chatIdOf(message);
  return Boolean(chatId && appointmentReminderTestChatIds.has(chatId));
}

async function resolveAppointmentReminderMentionSender(groupName, message, sender) {
  if (isAppointmentReminderTestChat(message)) {
    return sender?.id ? sender : null;
  }
  return await resolveBeauticianMentionSender(groupName);
}

function appointmentReminderDailyDir(date) {
  return path.join(
    SERVICE_ANALYSIS_EXPERIMENTS_DIR,
    `${formatCompactDate(date)}${APPOINTMENT_REMINDER_DAILY_DIR_SUFFIX || '客情提醒'}`
  );
}

async function downloadAppointmentImageResource(message, attachment, sender) {
  const targetDir = path.join(downloadsDir, 'appointment_sheets');
  await mkdir(targetDir, { recursive: true });
  const timestamp = formatFileTimestamp(messageDate(message));
  const senderName = safeNamePart(sender?.name || '发送人未知');
  const fileName = sanitizeFileName(`${timestamp}-${senderName}-${attachment.fileName || '预约表.jpg'}`);
  const filePath = path.join(targetDir, fileName);

  for (let attempt = 1; attempt <= feishuFileDownloadMaxAttempts; attempt += 1) {
    try {
      await downloadMessageResourceHttp(message, attachment, filePath, attempt);
      return filePath;
    } catch (error) {
      const detail = summarizeHttpError(error);
      console.warn(
        `预约表图片下载失败：${message.message_id}，第 ${attempt}/${feishuFileDownloadMaxAttempts} 次，${detail}`
      );
      if (attempt >= feishuFileDownloadMaxAttempts) {
        throw new Error(`预约表图片下载失败，已重试 ${feishuFileDownloadMaxAttempts} 次：${detail}`);
      }
      await sleep(Math.min(20_000, attempt * 3_000));
    }
  }
  throw new Error('APPOINTMENT_IMAGE_DOWNLOAD_FAILED');
}

function buildAppointmentExtractionInput(imagePath, message, sender) {
  return [
    '请读取下面本地图片路径中的内容，并判断是否为美容院每日预约登记表。',
    '',
    `图片路径：${imagePath}`,
    '',
    '背景说明：',
    '- 这是“美丽永恒花城店预约表”一类的纸质表格照片。',
    '- 第一行通常是美容师简称或名字，第一列通常是时间，但照片可能被遮挡或倾斜。',
    '- 单元格里可能手写客户名、预约到店时间、项目或简单备注。',
    '- 美容师简称映射：琴=淑琴，可=可可，妃=妃妃，靓=陈靓靓；靓靓和陈靓靓是同一个人。',
    '- 只有清楚看见以上简称或已知姓名时，name 才填写归一后的美容师名。',
    '- 如果表头不是以上简称、字迹模糊或你不确定，不要猜美容师名；raw_name 写看到的字，name 写“待确认”。',
    '',
    '识别要求：',
    '- 只提取能从图片中看见或高度确定的信息，不要补写看不见的时间或客户。',
    '- 如果左侧时间被遮挡，可以从单元格手写时间提取；仍不能确定则写“时间未识别”。',
    '- 如果客户名看不清但像有效预约，可写“客户名未识别”，并在 note 说明。',
    '- 如果不是预约表，或没有任何有效预约，is_appointment_table=false。',
    '',
    '只输出 JSON，不要输出 Markdown 代码围栏。',
    'JSON 格式：',
    '{"is_appointment_table":true,"table_date":"YYYY-MM-DD或空","source_note":"一句话说明","beauticians":[{"raw_name":"表头原文","name":"归一后的美容师名或待确认","appointments":[{"time":"到店时间或时间未识别","customer":"客户名或客户名未识别","project":"项目/备注或空","note":"识别依据或疑点","confidence":0.0}]}]}',
    '',
    '消息元信息：',
    `- 飞书消息：${message.message_id}`,
    `- 发送人：${sender?.name || '未知'}`,
    `- 发送时间：${formatChineseDateTime(messageDate(message))}`,
  ].join('\n');
}

function normalizeAppointmentTime(value) {
  const text = String(value || '')
    .replace(/[：.]/g, ':')
    .replace(/\s+/g, '')
    .trim();
  if (!text || /未识别|未知|不清/i.test(text)) return '时间未识别';
  const match = text.match(/(?:上午|下午|晚上|中午)?\d{1,2}:\d{2}/) || text.match(/\d{1,2}点(?:半|\d{0,2}分?)?/);
  return match?.[0] || text.slice(0, 20);
}

function normalizeAppointmentCustomer(value) {
  const raw = String(value || '').trim();
  if (!raw || /未识别|未知|不清|看不清|无法确认/.test(raw)) return '客户名未识别';
  const text = normalizeEntityName(
    raw
      .replace(/客户[:：]?/g, '')
      .replace(/预约|到店|时间未识别|客户名未识别|未识别|未知/g, '')
      .replace(/[，。,.!?！？:：；;、"'“”‘’（）()[\]【】]/g, '')
  );
  if (!text || /未识别|未知|不清|看不清|无法确认/.test(text)) return '客户名未识别';
  return text || '客户名未识别';
}

function normalizeAppointmentExtraction(json, fallbackDate) {
  const groups = new Map();
  const beauticians = Array.isArray(json?.beauticians)
    ? json.beauticians
    : Array.isArray(json?.groups)
      ? json.groups
      : [];

  for (const rawGroup of beauticians) {
    const rawName = rawGroup?.raw_name || rawGroup?.rawName || rawGroup?.name || rawGroup?.beautician || '';
    const groupName = normalizeAppointmentBeauticianGroupName(rawName, rawGroup?.name || rawName);
    const name = groupName.name;
    if (!name) continue;
    const appointments = Array.isArray(rawGroup?.appointments) ? rawGroup.appointments : [];
    for (const rawAppointment of appointments) {
      const customer = normalizeAppointmentCustomer(
        rawAppointment?.customer || rawAppointment?.customer_name || rawAppointment?.name || rawAppointment?.client
      );
      const time = normalizeAppointmentTime(
        rawAppointment?.time || rawAppointment?.arrival_time || rawAppointment?.appointment_time
      );
      const project = String(rawAppointment?.project || rawAppointment?.service || '').trim();
      const note = String(rawAppointment?.note || rawAppointment?.memo || '').trim();
      const confidence = Math.min(Math.max(parseNumber(rawAppointment?.confidence, 0.6), 0), 1);
      if (customer === '客户名未识别' && time === '时间未识别') continue;
      if (customer === '客户名未识别' && confidence < 0.35) continue;
      if (!groups.has(name)) {
        groups.set(name, {
          rawName: groupName.rawName || rawName || name,
          name,
          unknownBeautician: groupName.unknownBeautician,
          appointments: [],
        });
      }
      groups.get(name).appointments.push({
        customer,
        time,
        project,
        note,
        confidence,
      });
    }
  }

  const tableDate = parseDateFromRecordingName(json?.table_date || json?.date, fallbackDate) || fallbackDate;
  return {
    isAppointmentTable: json?.is_appointment_table === true || json?.isAppointmentTable === true || groups.size > 0,
    tableDate,
    sourceNote: String(json?.source_note || json?.note || '').trim(),
    groups: [...groups.values()].filter((group) => group.appointments.length),
  };
}

async function extractAppointmentTableFromImage(imagePath, message, sender) {
  const outputDir = path.join(transcriptsDir, message.message_id, 'appointment_reminder');
  const input = buildAppointmentExtractionInput(imagePath, message, sender);
  console.log(`预约表识别开始：${message.message_id}，图片=${imagePath}`);
  const result = await runCodexTextTask(
    input,
    outputDir,
    'codex_appointment_extract',
    'codex-appointment-extract',
    {
      timeoutMs: APPOINTMENT_REMINDER_TIMEOUT_MS,
      reasoningEffort: APPOINTMENT_REMINDER_IMAGE_OCR_REASONING_EFFORT || 'medium',
    }
  );
  const json = extractJsonFromAiOutput(result.text, '预约表识别 Codex 输出');
  await writeFile(path.join(outputDir, 'appointment_extract.json'), `${JSON.stringify(json, null, 2)}\n`, 'utf8');
  const normalized = normalizeAppointmentExtraction(json, messageDate(message));
  console.log(
    `预约表识别完成：${message.message_id}，is=${normalized.isAppointmentTable}，美容师=${normalized.groups.length}，预约=${normalized.groups.reduce((sum, group) => sum + group.appointments.length, 0)}`
  );
  return normalized;
}

async function buildAppointmentCustomerContexts(appointments) {
  const maxContextChars = Math.max(12000, parseInteger(APPOINTMENT_REMINDER_MAX_CONTEXT_CHARS, 60000));
  const maxRelated = Math.max(1, parseInteger(APPOINTMENT_REMINDER_SEARCH_FILE_LIMIT, 6));
  const allCustomerProfiles = await readProfileFiles(customerProfilesDir(), 10000);
  const contexts = [];
  const perCustomerBudget = Math.max(4000, Math.floor(maxContextChars / Math.max(appointments.length, 1)));

  for (const appointment of appointments) {
    const customerName = appointment.customer;
    const hasIdentifiedCustomer = customerName && customerName !== '客户名未识别';
    const matchedProfiles = hasIdentifiedCustomer
      ? allCustomerProfiles.filter((profile) => profileMatchesEntity(profile, customerName)).slice(0, 2)
      : [];
    const relatedFiles = hasIdentifiedCustomer
      ? await findRelatedTextFilesByKeyword(
          [RAW_MATERIAL_REPO_DIR, SERVICE_ANALYSIS_EXPERIMENTS_DIR],
          customerName,
          { limit: maxRelated, maxCharsPerFile: 4000 }
        )
      : [];

    contexts.push({
      ...appointment,
      hasProfile: matchedProfiles.length > 0,
      profileContext: truncateText(formatProfileContext(`客户画像：${customerName}`, matchedProfiles), Math.floor(perCustomerBudget * 0.55)),
      relatedContext: truncateText(formatRelatedFilesContext(`客户相关历史服务材料：${customerName}`, relatedFiles), Math.floor(perCustomerBudget * 0.45)),
    });
  }
  return contexts;
}

function buildAppointmentReminderFallbackHtml(group, date, customerContexts) {
  const appointmentCards = customerContexts.map((item) => {
    const hasProfile = item.hasProfile && item.customer !== '客户名未识别';
    const profileText = hasProfile
      ? '已找到客户画像，请结合过往偏好与近期反馈服务，重点延续客户在意的体验点。'
      : '暂未找到客户画像，先做好基础接待、现场反馈和服务后客情补充。';
    const script = hasProfile
      ? '推荐开场：姐，今天我会先根据您之前比较在意的地方重点观察，有不舒服或想加强的位置随时告诉我。'
      : '推荐开场：姐，今天您先放松体验，过程中哪里需要调整您随时告诉我，下次我也能更贴合您的习惯来安排服务。';
    return `
      <section class="card">
        <div class="time">${escapeHtmlText(item.time)}</div>
        <h2>${escapeHtmlText(item.customer)}</h2>
        ${item.project ? `<p class="muted">项目/备注：${escapeHtmlText(item.project)}</p>` : ''}
        <p>${escapeHtmlText(profileText)}</p>
        <p class="script">${escapeHtmlText(script)}</p>
      </section>`;
  }).join('\n');

  return `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <title>客情提醒｜美容师：${escapeHtmlText(group.name)}｜日期：${escapeHtmlText(formatChineseDate(date))}</title>
  <style>
    body{margin:0;background:#f6f7f9;color:#1f2933;font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;}
    .page{max-width:980px;margin:0 auto;padding:52px 48px 56px;}
    .eyebrow{display:inline-block;padding:7px 12px;border-radius:999px;background:#eef5ff;color:#345a8a;font-weight:700;font-size:14px;}
    h1{font-size:34px;line-height:1.25;margin:18px 0 10px;letter-spacing:0;}
    .sub{color:#697586;font-size:16px;margin-bottom:24px;}
    .grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px;}
    .card{background:#fff;border:1px solid #e4e7ec;border-radius:8px;padding:22px;box-shadow:0 8px 24px rgba(16,24,40,.06);}
    .time{font-size:14px;font-weight:800;color:#0f766e;margin-bottom:8px;}
    h2{font-size:24px;line-height:1.3;margin:0 0 12px;}
    p{font-size:16px;line-height:1.75;margin:10px 0;}
    .muted{color:#667085;}
    .script{border-left:4px solid #2f80ed;background:#f2f7ff;padding:12px 14px;border-radius:6px;}
  </style>
</head>
<body>
  <main class="page">
    <span class="eyebrow">客情提醒 · 今日预约</span>
    <h1>客情提醒｜美容师：${escapeHtmlText(group.name)}｜日期：${escapeHtmlText(formatChineseDate(date))}</h1>
    <div class="sub">预约客户 ${customerContexts.length} 位，请按到店时间提前准备。</div>
    <div class="grid">${appointmentCards}</div>
  </main>
</body>
</html>`;
}

function displayAppointmentCustomerName(name) {
  return !name || name === '客户名未识别' ? '客户名待确认' : name;
}

function displayAppointmentTime(time) {
  return !time || time === '时间未识别' ? '时间待确认' : time;
}

function appointmentContextText(item) {
  return `${item.profileContext || ''}\n${item.relatedContext || ''}`;
}

function deriveAppointmentServiceNote(item) {
  if (!item.hasProfile || item.customer === '客户名未识别') {
    return '暂无历史客情，先确认今天状态、力度和重点部位。';
  }

  const text = appointmentContextText(item);
  const points = [];
  if (/敏感|泛红|刺|干|补水|晒|舒缓|红血丝/.test(text)) points.push('皮肤感受');
  if (/肩颈|腰|背|酸|累|疲劳|拨筋|手法/.test(text)) points.push('身体反馈');
  if (/睡眠|失眠|早醒|眼|疲惫/.test(text)) points.push('睡眠与眼部疲劳');
  if (/孩子|家庭|出行|旅行|工作|通勤/.test(text)) points.push('近况关心');
  if (!points.length) return '已有客情沉淀，先复述上次重点，再确认今天状态。';
  return `重点留意${points.slice(0, 2).join('、')}，开场先确认今天状态。`;
}

function deriveAppointmentScript(item) {
  if (!item.hasProfile || item.customer === '客户名未识别') {
    return '姐，今天我先确认一下您最想放松或改善的位置，过程中力度和感受您随时告诉我。';
  }
  const text = appointmentContextText(item);
  if (/敏感|泛红|刺|干|补水|晒|舒缓|红血丝/.test(text)) {
    return '姐，今天我先看看您皮肤的干敏和舒适度，护理过程中有刺感或不舒服随时告诉我。';
  }
  if (/肩颈|腰|背|酸|累|疲劳|拨筋|手法/.test(text)) {
    return '姐，今天我先帮您确认肩颈和身体哪里最紧，力度按您舒服的节奏来。';
  }
  if (/睡眠|失眠|早醒|眼|疲惫/.test(text)) {
    return '姐，今天我会多留意眼周和放松感，您最近休息状态怎么样也可以跟我说说。';
  }
  return '姐，今天我先按您之前比较在意的地方重点看一下，过程中哪里需要调整您随时告诉我。';
}

function buildAppointmentReminderBoardHtml(groups, date, preparedGroups) {
  const totalAppointments = preparedGroups.reduce((sum, group) => sum + group.customerContexts.length, 0);
  const sections = preparedGroups.map((group) => {
    const rows = group.customerContexts.map((item) => {
      const serviceNote = deriveAppointmentServiceNote(item);
      const script = deriveAppointmentScript(item);
      const project = item.project ? `<span class="pill">备注：${escapeHtmlText(item.project)}</span>` : '';
      const uncertain = item.customer === '客户名未识别' || item.time === '时间未识别'
        ? '<span class="warn">待确认</span>'
        : '';
      return `
        <div class="appt-row">
          <div class="time">${escapeHtmlText(displayAppointmentTime(item.time))}</div>
          <div class="main">
            <div class="customer-line">
              <strong>${escapeHtmlText(displayAppointmentCustomerName(item.customer))}</strong>
              ${project}
              ${uncertain}
            </div>
            <div class="tips">
              <span>注意：${escapeHtmlText(serviceNote)}</span>
              <span>话术：${escapeHtmlText(script)}</span>
            </div>
          </div>
        </div>`;
    }).join('\n');
    const title = group.unknownBeautician
      ? `表头待确认（识别：${group.rawName}）`
      : group.name;
    const subtitle = group.unknownBeautician
      ? '请店长确认该列对应美容师'
      : `${group.customerContexts.length} 位预约客户`;
    return `
      <section class="beautician-card ${group.unknownBeautician ? 'unknown' : ''}">
        <div class="section-head">
          <h2>${escapeHtmlText(title)}</h2>
          <span>${escapeHtmlText(subtitle)}</span>
        </div>
        <div class="rows">${rows}</div>
      </section>`;
  }).join('\n');

  return `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <title>客情提醒｜${escapeHtmlText(formatChineseDate(date))}</title>
  <style>
    *{box-sizing:border-box}
    html,body{margin:0;background:#f7f2ec;color:#25211d;font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;letter-spacing:0}
    .page{width:1080px;margin:0 auto;padding:28px}
    .panel{background:#fffdfb;border:1px solid #eadfd2;border-radius:8px;box-shadow:0 10px 30px rgba(49,36,23,.08);padding:28px 30px 30px}
    .header{display:flex;justify-content:space-between;gap:20px;align-items:flex-start;border-bottom:1px solid #eee4da;padding-bottom:18px;margin-bottom:18px}
    .eyebrow{display:inline-block;font-size:13px;font-weight:800;color:#8b5e35;background:#f3e7d8;border-radius:999px;padding:6px 10px;margin-bottom:10px}
    h1{font-size:30px;line-height:1.22;margin:0 0 8px;font-weight:900}
    .meta{font-size:15px;color:#746a60;line-height:1.6}
    .summary{display:flex;gap:10px;flex-wrap:wrap;justify-content:flex-end}
    .summary span{background:#f8f4ef;border:1px solid #eadfd2;border-radius:999px;padding:8px 12px;font-size:14px;font-weight:700;color:#6d5843}
    .beautician-card{border:1px solid #eadfd2;border-radius:8px;background:#fff;margin-top:14px;overflow:hidden}
    .beautician-card.unknown{border-style:dashed;background:#fffefa}
    .section-head{display:flex;align-items:center;justify-content:space-between;gap:16px;background:#fbf7f2;border-bottom:1px solid #eadfd2;padding:14px 18px}
    h2{font-size:22px;line-height:1.25;margin:0;font-weight:900}
    .section-head span{font-size:13px;color:#8a7a69;font-weight:700}
    .rows{padding:4px 0}
    .appt-row{display:grid;grid-template-columns:96px minmax(0,1fr);gap:14px;padding:13px 18px;border-top:1px solid #f0e8df}
    .appt-row:first-child{border-top:0}
    .time{font-size:18px;font-weight:900;color:#8b5e35;white-space:nowrap;padding-top:2px}
    .customer-line{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:6px}
    .customer-line strong{font-size:18px}
    .pill,.warn{font-size:12px;font-weight:800;border-radius:999px;padding:4px 8px}
    .pill{background:#f2eee9;color:#7a6550}
    .warn{background:#fff4d9;color:#9a6500}
    .tips{display:grid;grid-template-columns:1fr;gap:4px;color:#4f463e;font-size:15px;line-height:1.55}
    .footer{border-top:1px solid #eee4da;margin-top:18px;padding-top:14px;color:#8a7a69;font-size:13px;display:flex;justify-content:space-between;gap:16px}
  </style>
</head>
<body>
  <main class="page">
    <div class="panel">
      <header class="header">
        <div>
          <div class="eyebrow">美丽永恒花城店 · 今日客情</div>
          <h1>客情提醒｜${escapeHtmlText(formatChineseDate(date))}</h1>
          <div class="meta">按预约表识别生成，信息不清处已标注“待确认”。</div>
        </div>
        <div class="summary">
          <span>美容师 ${groups.length} 位</span>
          <span>预约 ${totalAppointments} 条</span>
        </div>
      </header>
      ${sections}
      <footer class="footer">
        <span>提醒内容仅供店内接待参考，客户客情不足时请以现场确认和服务反馈为准。</span>
        <strong>客情提醒</strong>
      </footer>
    </div>
  </main>
</body>
</html>`;
}

function appointmentBeauticianDisplayName(group) {
  if (!group?.unknownBeautician) return group?.name || '美容师待确认';
  return `表头待确认（识别：${group.rawName || '未识别'}）`;
}

function buildAppointmentReminderSingleHtml(group, date, customerContexts) {
  const rows = customerContexts.map((item) => {
    const serviceNote = deriveAppointmentServiceNote(item);
    const script = deriveAppointmentScript(item);
    const project = item.project ? `<span class="pill">备注：${escapeHtmlText(item.project)}</span>` : '';
    const uncertain = item.customer === '客户名未识别' || item.time === '时间未识别'
      ? '<span class="warn">待确认</span>'
      : '';
    return `
      <section class="appt-card">
        <div class="topline">
          <div>
            <span class="time">${escapeHtmlText(displayAppointmentTime(item.time))}</span>
            <h2>${escapeHtmlText(displayAppointmentCustomerName(item.customer))}</h2>
          </div>
          <div class="badges">${project}${uncertain}</div>
        </div>
        <div class="tip-row">
          <strong>服务注意</strong>
          <span>${escapeHtmlText(serviceNote)}</span>
        </div>
        <div class="tip-row">
          <strong>推荐话术</strong>
          <span>${escapeHtmlText(script)}</span>
        </div>
      </section>`;
  }).join('\n');
  const displayName = appointmentBeauticianDisplayName(group);
  const unknownNote = group.unknownBeautician
    ? '<div class="notice">表头识别不确定，请店长确认这列对应的美容师后再执行。</div>'
    : '';

  return `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <title>客情提醒｜美容师：${escapeHtmlText(displayName)}｜日期：${escapeHtmlText(formatChineseDate(date))}</title>
  <style>
    *{box-sizing:border-box}
    html,body{margin:0;background:#f7f2ec;color:#25211d;font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;letter-spacing:0}
    .page{width:920px;margin:0 auto;padding:24px}
    .panel{background:#fffdfb;border:1px solid #eadfd2;border-radius:8px;box-shadow:0 10px 28px rgba(49,36,23,.08);padding:26px 28px 28px}
    .header{display:flex;justify-content:space-between;align-items:flex-start;gap:18px;border-bottom:1px solid #eee4da;padding-bottom:16px;margin-bottom:16px}
    .eyebrow{display:inline-block;font-size:13px;font-weight:800;color:#8b5e35;background:#f3e7d8;border-radius:999px;padding:6px 10px;margin-bottom:10px}
    h1{font-size:28px;line-height:1.26;margin:0 0 8px;font-weight:900}
    .meta{font-size:15px;color:#746a60}
    .count{white-space:nowrap;background:#f8f4ef;border:1px solid #eadfd2;border-radius:999px;padding:8px 12px;font-size:14px;font-weight:800;color:#6d5843}
    .notice{border:1px dashed #e7b56b;background:#fff8e8;color:#8a5a15;border-radius:8px;padding:11px 13px;font-size:14px;font-weight:700;margin-bottom:12px}
    .appt-card{border:1px solid #eadfd2;border-radius:8px;background:#fff;margin-top:12px;padding:16px 18px}
    .topline{display:flex;justify-content:space-between;gap:12px;align-items:flex-start;border-bottom:1px solid #f0e8df;padding-bottom:10px;margin-bottom:10px}
    .time{display:inline-block;font-size:18px;font-weight:900;color:#8b5e35;margin-bottom:5px}
    h2{font-size:23px;line-height:1.25;margin:0;font-weight:900}
    .badges{display:flex;gap:6px;flex-wrap:wrap;justify-content:flex-end}
    .pill,.warn{font-size:12px;font-weight:800;border-radius:999px;padding:4px 8px}
    .pill{background:#f2eee9;color:#7a6550}
    .warn{background:#fff4d9;color:#9a6500}
    .tip-row{display:grid;grid-template-columns:86px minmax(0,1fr);gap:10px;padding:7px 0;font-size:15px;line-height:1.55}
    .tip-row strong{color:#8b5e35}
    .footer{border-top:1px solid #eee4da;margin-top:16px;padding-top:12px;color:#8a7a69;font-size:13px;text-align:right}
  </style>
</head>
<body>
  <main class="page">
    <div class="panel">
      <header class="header">
        <div>
          <div class="eyebrow">美丽永恒花城店 · 客情提醒</div>
          <h1>客情提醒｜美容师：${escapeHtmlText(displayName)}</h1>
          <div class="meta">日期：${escapeHtmlText(formatChineseDate(date))}，请按到店时间提前确认接待重点。</div>
        </div>
        <div class="count">${customerContexts.length} 位客户</div>
      </header>
      ${unknownNote}
      ${rows}
      <footer class="footer">仅供店内接待参考，客情不足时以现场确认和服务反馈为准。</footer>
    </div>
  </main>
</body>
</html>`;
}

async function generateAppointmentReminderBoard(extraction, message) {
  const outputDir = path.join(transcriptsDir, message.message_id, 'appointment_reminder');
  await mkdir(outputDir, { recursive: true });
  const preparedGroups = [];
  for (const group of extraction.groups) {
    preparedGroups.push({
      ...group,
      customerContexts: await buildAppointmentCustomerContexts(group.appointments),
    });
  }
  const baseName = safeNamePart(`${formatFileTimestamp(extraction.tableDate)}-预约表-客情提醒`, '客情提醒');
  const htmlPath = path.join(outputDir, `${baseName}.html`);
  const screenshotPath = path.join(outputDir, `${baseName}.jpg`);
  const html = buildAppointmentReminderBoardHtml(extraction.groups, extraction.tableDate, preparedGroups);
  await writeFile(htmlPath, html, 'utf8');
  await screenshotHtml(htmlPath, screenshotPath, { compact: true });
  console.log(`客情提醒总览截图完成：${screenshotPath}`);
  return {
    htmlPath,
    screenshotPath,
    preparedGroups,
  };
}

async function buildAppointmentReminderInput(group, date, customerContexts) {
  const promptText = await readFile(APPOINTMENT_REMINDER_PROMPT_PATH, 'utf8');
  const beauticianProfiles = (await readProfileFiles(beauticianProfilesDir(), 10000))
    .filter((profile) => profileMatchesEntity(profile, group.name));
  const appointmentsJson = customerContexts.map((item) => ({
    time: item.time,
    customer: item.customer,
    project: item.project,
    note: item.note,
    confidence: item.confidence,
    has_customer_profile: item.hasProfile,
  }));
  const profileContext = [
    formatProfileContext(`美容师画像：${group.name}`, beauticianProfiles),
    '',
    ...customerContexts.map((item) => [
      `--- ${item.customer} 上下文 ---`,
      item.profileContext,
      '',
      item.relatedContext,
    ].join('\n')),
  ].join('\n');

  return [
    '请根据下面的客情提醒 Prompt、预约信息和客户画像，为指定美容师生成一张可截图发送到飞书群的 HTML 客情提醒。',
    '',
    '只输出完整 HTML，不要输出 Markdown 代码围栏，不要解释。',
    '',
    '本次元信息：',
    `- 美容师：${group.name}`,
    `- 日期：${formatChineseDate(date)}`,
    `- 标题：客情提醒｜美容师：${group.name}｜日期：${formatChineseDate(date)}`,
    '',
    '预约信息 JSON：',
    JSON.stringify(appointmentsJson, null, 2),
    '',
    '关键要求：',
    '- 只针对这位美容师输出，不要写其他美容师。',
    '- 每个客户控制 3 个短点：到店时间、服务注意点、推荐沟通话术。',
    '- 如果客户没有画像，不要编造性格、身体情况、项目偏好，只提醒到店时间，并提醒美容师做好现场反馈和客情补充。',
    '- 禁止出现“录音、录制、录一下、记录沟通音频”等字样。',
    '- 页面主标题必须包含美容师名和日期。',
    '- HTML 视觉风格要简洁、温暖、专业，适合店长和美容师快速扫读。',
    '',
    '--- 客情提醒 Prompt ---',
    promptText,
    '',
    '--- 客户画像与相关材料 ---',
    truncateText(profileContext, APPOINTMENT_REMINDER_MAX_CONTEXT_CHARS),
  ].join('\n');
}

async function generateAppointmentReminderForBeautician(group, date, message) {
  const outputDir = path.join(transcriptsDir, message.message_id, 'appointment_reminder');
  await mkdir(outputDir, { recursive: true });
  const customerContexts = await buildAppointmentCustomerContexts(group.appointments);
  const baseName = safeNamePart(`${formatFileTimestamp(date)}-${group.name}-客情提醒`, '客情提醒');
  const htmlPath = path.join(outputDir, `${baseName}.html`);
  const screenshotPath = path.join(outputDir, `${baseName}.jpg`);
  console.log(`客情提醒生成开始：美容师=${group.name}，预约=${group.appointments.length}`);
  const html = buildAppointmentReminderSingleHtml(group, date, customerContexts);

  await writeFile(htmlPath, html, 'utf8');
  await screenshotHtml(htmlPath, screenshotPath, { compact: true });
  console.log(`客情提醒截图完成：美容师=${group.name}，${screenshotPath}`);
  return {
    group,
    htmlPath,
    screenshotPath,
  };
}

async function archiveAppointmentReminderArtifacts(results, date, senderName) {
  const targetDir = appointmentReminderDailyDir(date);
  await mkdir(targetDir, { recursive: true });
  const copiedPaths = [];
  for (const result of results) {
    copiedPaths.push(await copyRawMaterialFile(result.htmlPath, targetDir));
    copiedPaths.push(await copyRawMaterialFile(result.screenshotPath, targetDir));
  }
  return await syncBl71ArtifactsToGithub(copiedPaths, date, senderName, '预约表客情提醒');
}

async function resolveAppointmentReminderMentionSenders(groups, message, sender) {
  if (isAppointmentReminderTestChat(message)) {
    return sender?.id ? [sender] : [];
  }
  const senders = [];
  const seenIds = new Set();
  for (const group of groups) {
    if (group.unknownBeautician) continue;
    const mentionSender = await resolveBeauticianMentionSender(group.name);
    if (!mentionSender?.id || seenIds.has(mentionSender.id)) continue;
    seenIds.add(mentionSender.id);
    senders.push(mentionSender);
  }
  return senders;
}

function mentionTextForSenders(senders) {
  const seenIds = new Set();
  return senders
    .filter((sender) => {
      if (!sender?.id || seenIds.has(sender.id)) return false;
      seenIds.add(sender.id);
      return true;
    })
    .map(atUser)
    .filter(Boolean)
    .join(' ');
}

async function processAppointmentSheetMessage(message, sender) {
  if (!appointmentReminderEnabled()) return false;
  const attachment = getAppointmentImageAttachment(message);
  if (!attachment) return false;
  const imageDedupeKey = attachment.fileKey ? `appointment-image:${attachment.fileKey}` : '';
  if (imageDedupeKey && appointmentReminderImageKeys.has(imageDedupeKey)) {
    console.log(`跳过重复预约表图片事件：${message.message_id}，image_key=${attachment.fileKey}`);
    return true;
  }
  if (isProcessedMessageRecorded(message.message_id) || isRecentlyCompletedProcessing(message.message_id)) {
    console.log(`跳过重复预约表处理：${message.message_id} 已处理。`);
    return true;
  }

  if (imageDedupeKey) appointmentReminderImageKeys.add(imageDedupeKey);
  try {
    const imagePath = await downloadAppointmentImageResource(message, attachment, sender);
    await replyTextOrSendToChat(message, '亲爱的，预约表我已收到，我马上识别并整理客情提醒。', sender);
    const extraction = await extractAppointmentTableFromImage(imagePath, message, sender);
    if (!extraction.isAppointmentTable) {
      console.log(`图片不是预约表，跳过：${message.message_id}`);
      if (imageDedupeKey) appointmentReminderImageKeys.delete(imageDedupeKey);
      return false;
    }
    if (!extraction.groups.length) {
      await replyTextOrSendToChat(
        message,
        '亲爱的，我看到了预约表，但没有稳定识别到客户和到店时间。建议重新拍一张包含表头和左侧时间的照片。',
        sender
      );
      if (imageDedupeKey) appointmentReminderImageKeys.delete(imageDedupeKey);
      return true;
    }

    const appointmentCount = extraction.groups.reduce((sum, group) => sum + group.appointments.length, 0);
    await replyTextOrSendToChat(
      message,
      `亲爱的，我识别到 ${extraction.groups.length} 位美容师、${appointmentCount} 条预约，正在生成客情提醒。`,
      sender
    );

    const isTestChat = isAppointmentReminderTestChat(message);
    if (isTestChat) {
      console.log(
        `预约表测试群模式启用：chat_id=${chatIdOf(message)}，所有客情提醒将 @ 发图人 ${sender?.name || '未知'}。`
      );
    }

    const results = [];
    const unresolvedMentionGroups = [];
    for (const group of extraction.groups) {
      const result = await generateAppointmentReminderForBeautician(group, extraction.tableDate, message);
      results.push(result);
      const mentionSender = group.unknownBeautician
        ? null
        : await resolveAppointmentReminderMentionSender(group.name, message, sender);
      const mentionText = mentionSender ? atUser(mentionSender) : '';
      if (!mentionSender && !group.unknownBeautician && !isTestChat) {
        unresolvedMentionGroups.push(group.name);
      }
      const displayName = appointmentBeauticianDisplayName(group);
      const body = group.unknownBeautician
        ? `亲爱的，${displayName} 的客情提醒已整理，但表头美容师需要确认。`
        : `亲爱的，${group.name} 的客情提醒已整理，请查收。`;
      await replyTextOrSendToChat(
        message,
        [mentionText, body].filter(Boolean).join(' '),
        null
      );
      await replyImageOrSendToChat(message, result.screenshotPath);
    }

    if (unresolvedMentionGroups.length) {
      console.warn(`以下美容师未能解析到可 @ 的飞书 open_id：${unresolvedMentionGroups.join('、')}`);
    }

    void enqueueGithubSync('客情提醒 GitHub 归档', async () => {
      const gitResult = await archiveAppointmentReminderArtifacts(results, extraction.tableDate, sender?.name || '未知');
      if (gitResult.pushed) {
        console.log('客情提醒已后台上传到 GitHub。');
      } else if (gitResult.committed) {
        console.log('客情提醒已后台提交到 GitHub 仓库本地分支。');
      } else {
        console.log(`客情提醒 GitHub 归档无新增变更：${gitResult.reason || 'unknown'}`);
      }
      return gitResult;
    });
    await markProcessingCompleted(message.message_id, {
      kind: 'appointment_reminder',
      senderName: sender?.name || '',
      label: '预约表客情提醒',
    });
    return true;
  } catch (error) {
    if (imageDedupeKey) appointmentReminderImageKeys.delete(imageDedupeKey);
    throw error;
  }
}

function buildTranscriptFileName(date, senderName, originalStem, options = {}) {
  if (normalizeAnalysisType(options.analysisType) === ANALYSIS_TYPE_SERVICE) {
    return `${buildCustomerServiceFileBase(
      date,
      options.beauticianName || senderName,
      options.customerName,
      originalStem,
      '逐字稿'
    )}.txt`;
  }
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

async function sendImageToChat(chatId, imagePath) {
  if (!chatId) throw new Error('CHAT_ID_MISSING');
  const imageKey = await uploadImImage(imagePath);
  await client.im.v1.message.create({
    params: { receive_id_type: 'chat_id' },
    data: {
      receive_id: chatId,
      msg_type: 'image',
      content: JSON.stringify({ image_key: imageKey }),
    },
  });
}

async function replyImageOrSendToChat(message, imagePath) {
  try {
    await replyImage(message.message_id, imagePath);
  } catch (error) {
    if (!isFeishuMessageWithdrawnError(error)) throw error;
    const chatId = chatIdOf(message);
    console.warn(`原消息已撤回，改为直接发送图片到群：${message.message_id} -> ${chatId || 'no-chat'}`);
    await sendImageToChat(chatId, imagePath);
  }
}

function contentTypeFor(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  const types = {
    '.aac': 'audio/aac',
    '.avi': 'video/x-msvideo',
    '.bmp': 'image/bmp',
    '.flv': 'video/x-flv',
    '.flac': 'audio/flac',
    '.heic': 'image/heic',
    '.heif': 'image/heif',
    '.jpeg': 'image/jpeg',
    '.jpg': 'image/jpeg',
    '.m4a': 'audio/mp4',
    '.mkv': 'video/x-matroska',
    '.mov': 'video/quicktime',
    '.mp3': 'audio/mpeg',
    '.mp4': 'video/mp4',
    '.ogg': 'audio/ogg',
    '.opus': 'audio/ogg',
    '.png': 'image/png',
    '.txt': 'text/plain; charset=utf-8',
    '.wav': 'audio/wav',
    '.webm': 'audio/webm',
    '.webp': 'image/webp',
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

async function findExistingTranscriptArtifact(messageId) {
  const outputDir = path.join(transcriptsDir, messageId);
  const rawJsonPath = path.join(outputDir, 'transcript_raw.json');
  const preferredPath = path.join(outputDir, 'transcript.txt');
  const preferredText = await readFileIfExists(preferredPath, 'utf8');
  if (preferredText.trim()) {
    return { outputDir, transcriptPath: preferredPath, rawJsonPath };
  }

  let entries = [];
  try {
    entries = await readdir(outputDir, { withFileTypes: true });
  } catch (error) {
    if (error?.code === 'ENOENT') return null;
    throw error;
  }

  const namedTranscript = entries
    .filter((entry) => entry.isFile() && entry.name.endsWith('-逐字稿.txt'))
    .sort((left, right) => left.name.localeCompare(right.name, 'zh-CN'))
    .at(-1);
  if (!namedTranscript) return null;
  const transcriptPath = path.join(outputDir, namedTranscript.name);
  const transcriptText = await readFileIfExists(transcriptPath, 'utf8');
  if (!transcriptText.trim()) return null;
  return { outputDir, transcriptPath, rawJsonPath };
}

async function processExistingTranscriptMessage(message, sender, options = {}) {
  const taskContext = options.taskContext;
  throwIfProcessingTaskExpired(taskContext, 'analysis_only_start');
  const artifact = await findExistingTranscriptArtifact(message.message_id);
  if (!artifact) {
    throw new Error(`EXISTING_TRANSCRIPT_NOT_FOUND:${message.message_id}`);
  }

  const rawJsonText = await readFileIfExists(artifact.rawJsonPath, 'utf8');
  const rawPayload = parseJson(rawJsonText, null);
  const transcriptText = String(
    rawPayload?.artifacts?.transcript
      || rawPayload?.raw_asr?.transcript
      || await readFile(artifact.transcriptPath, 'utf8')
  ).trim();
  if (!transcriptText) {
    throw new Error(`EXISTING_TRANSCRIPT_EMPTY:${message.message_id}`);
  }

  const attachment = getAttachment(message);
  const originalStem = stemOf(attachment?.fileName || '录音');
  const recordedAt = extractRecordingDateFromTranscriptText(transcriptText, messageDate(message)) || messageDate(message);
  console.log(
    `复用已有逐字稿重新分析：${message.message_id}，文件名=${originalStem}，来源=${artifact.transcriptPath}`
  );

  await processCompletedTranscription({
    message,
    sender,
    transcription: {
      text: `${transcriptText}\n`,
      outputDir: artifact.outputDir,
      rawJsonPath: artifact.rawJsonPath,
    },
    originalStem,
    audioDate: recordedAt,
    audioPath: null,
    taskContext,
    analysisTypeOverride: options.analysisTypeOverride || '',
  });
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
    await replyAudioProcessingFailureAndThrow(
      message,
      '这条录音已经下载成功，但超过 OpenAI 单次上传大小限制。后续需要加一个自动切分步骤再转写。',
      sender,
      options
    );
  }

  let transcription;
  try {
    throwIfProcessingTaskExpired(taskContext, 'audio_transcribe');
    transcription = await transcribeAudio(filePath, message.message_id, { taskContext });
    throwIfProcessingTaskExpired(taskContext, 'audio_transcribe');
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    if (error.message === 'OPENAI_API_KEY_MISSING') {
      await replyAudioProcessingFailureAndThrow(
        message,
        '录音已经下载成功。本地还没配置 OpenAI API Key，填好 .env 里的 OPENAI_API_KEY 后重启机器人，就可以自动转写。',
        sender,
        options
      );
    }
    if (error.message?.startsWith('VOLCENGINE_CONFIG_MISSING:')) {
      const missing = error.message.split(':')[1];
      await replyAudioProcessingFailureAndThrow(
        message,
        `录音已经下载成功，但豆包语音妙记配置还没填完整，缺少：${missing}。`,
        sender,
        options
      );
    }
    if (error.message?.startsWith('VOLCENGINE_CONFIG_INVALID:')) {
      await replyAudioProcessingFailureAndThrow(
        message,
        `录音已经下载成功，但豆包语音妙记配置不正确：${error.message.split(':')[1]}。`,
        sender,
        options
      );
    }
    if (error.message?.startsWith('FEISHU_MINUTES_CONFIG_MISSING:')) {
      const missing = error.message.split(':')[1];
      await replyAudioProcessingFailureAndThrow(
        message,
        `录音已经下载成功，但飞书妙记用户授权还没配置完整，缺少：${missing}。请先在电脑上运行 npm run auth:feishu-minutes 完成授权。`,
        sender,
        options
      );
    }
    if (error.message?.startsWith('FEISHU_MINUTES_FILE_TOO_LARGE:')) {
      const [, size, maxBytes] = error.message.split(':');
      await replyAudioProcessingFailureAndThrow(
        message,
        `录音已经下载成功，但文件太大，超过飞书妙记当前上传限制：${size} bytes / ${maxBytes} bytes。`,
        sender,
        options
      );
    }
    if (error.message === 'FEISHU_MINUTES_WEB_COOKIE_MISSING') {
      await replyAudioProcessingFailureAndThrow(
        message,
        '录音已经下载成功，但大文件需要走飞书妙记网页端原文件上传链路。请先在 .env 配置 FEISHU_MINUTES_WEB_COOKIE 后重启机器人。',
        sender,
        options
      );
    }
    if (error.message === 'FEISHU_MINUTES_WEB_COOKIE_MISSING_BV_CSRF_TOKEN') {
      await replyAudioProcessingFailureAndThrow(
        message,
        '录音已经下载成功，但 FEISHU_MINUTES_WEB_COOKIE 里缺少 bv_csrf_token，请从飞书妙记网页请求里复制完整 cookie。',
        sender,
        options
      );
    }
    if (error.message === 'FEISHU_MINUTES_WEB_QUOTA_EXCEEDED') {
      await replyAudioProcessingFailureAndThrow(
        message,
        '录音已经下载成功，但飞书妙记网页端提示妙记空间额度不足，请清理妙记空间后再处理。',
        sender,
        options
      );
    }
    if (Number(error?.feishuCode) === 1061043) {
      await replyAudioProcessingFailureAndThrow(
        message,
        '录音已经下载成功，但飞书云空间仍提示文件超过上传限制。我已在本地日志里记录错误；大文件需要配置 FEISHU_MINUTES_WEB_COOKIE 后走飞书妙记网页端原文件上传链路。',
        sender,
        options
      );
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
    analysisTypeOverride: options.analysisTypeOverride || '',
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
    analysisTypeOverride: options.analysisTypeOverride || '',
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
    analysisTypeOverride: options.analysisTypeOverride || '',
  });
  return true;
}

function enqueueRawMaterialArchiveGithubSync(rawMaterialArchivePromise, date, senderName, originalStem) {
  return enqueueGithubSync('逐字稿 GitHub 归档', async () => {
    const rawMaterialArchive = await rawMaterialArchivePromise;
    const rawMaterialError = rawMaterialArchive?.error || null;
    const rawMaterialResult = rawMaterialError ? null : rawMaterialArchive;
    if (rawMaterialError) {
      console.error('逐字稿未能复制到 GitHub 工程目录，跳过本次逐字稿归档推送。');
      return { committed: false, pushed: false, reason: 'raw_material_copy_failed' };
    }
    const copiedPaths = rawMaterialResult?.copiedPaths || [];
    if (!copiedPaths.length) {
      console.error('逐字稿 GitHub 归档没有可提交文件，跳过本次推送。');
      return { committed: false, pushed: false, reason: 'no_paths' };
    }
    return await syncBl71ArtifactsToGithub(copiedPaths, date, senderName, originalStem);
  });
}

async function processCompletedTranscription({
  message,
  sender,
  transcription,
  originalStem,
  audioDate,
  audioPath = null,
  taskContext = null,
  analysisTypeOverride = '',
}) {
  throwIfProcessingTaskExpired(taskContext, 'transcription_complete');
  const text = transcription.text || '';
  if (!text.trim()) {
    await replyText(message.message_id, '转写完成，但没有识别到可用文本。', sender);
    return;
  }

  const recordingNameMeta = resolveRecordingNameMetadata(originalStem, audioDate, audioPath);
  const resolvedSenderName = isUsableSenderName(sender?.name, sender?.id) ? sender.name : '';
  const beauticianName = canonicalBeauticianName(recordingNameMeta.beauticianName || resolvedSenderName) || '美容师未识别';
  const fallbackCustomerName = inferSingleCustomerNameFromRecordingStem(originalStem);
  const customerName = recordingNameMeta.customerName || fallbackCustomerName || '';
  const reportTitleDate = recordingNameMeta.date || audioDate;
  const senderName = safeNamePart(beauticianName);
  if (String(recordingNameMeta.source || '').startsWith('recording_name') || fallbackCustomerName) {
    console.log(
      `已从录音文件名识别美容师/客户：${recordingNameMeta.matchedStem || originalStem} -> 美容师=${recordingNameMeta.beauticianName || ''}，客户=${customerName}`
    );
  }
  let transcriptFileName = buildTranscriptFileName(audioDate, senderName, originalStem);
  const transcriptDocument = await buildTranscriptDocument(transcription, text, audioDate);
  let transcriptPath = await saveTranscript(message.message_id, transcriptDocument, transcriptFileName);
  throwIfProcessingTaskExpired(taskContext, 'transcript_save');
  if (transcription.outputDir) {
    await writeFile(path.join(transcription.outputDir, transcriptFileName), transcriptDocument, 'utf8');
  }
  console.log(`逐字稿已保存到 ${transcriptPath}`);

  let analysisProfile = analysisProfileForType(ANALYSIS_TYPE_SERVICE);
  if (serviceAnalysisEnabled()) {
    throwIfProcessingTaskExpired(taskContext, 'recording_type');
    const recordingTypeDecision = await detectRecordingType(
      transcriptPath,
      audioDate,
      senderName,
      originalStem,
      message.message_id,
      { taskContext, analysisTypeOverride }
    );
    const recordingType = normalizeAnalysisType(recordingTypeDecision.type);
    console.log(
      `录音类型识别结果：${formatAnalysisTypeLabel(recordingType)}，source=${recordingTypeDecision.source || '-'}，confidence=${recordingTypeDecision.confidence ?? '-'}，message=${message.message_id}`
    );

    if (recordingType === ANALYSIS_TYPE_SERVICE) {
      const serviceTranscriptFileName = buildTranscriptFileName(
        audioDate,
        senderName,
        originalStem,
        {
          analysisType: ANALYSIS_TYPE_SERVICE,
          beauticianName,
          customerName,
        }
      );
      if (serviceTranscriptFileName !== transcriptFileName) {
        const serviceTranscriptPath = path.join(transcriptsDir, serviceTranscriptFileName);
        await rename(transcriptPath, serviceTranscriptPath);
        if (transcription.outputDir) {
          const oldOutputPath = path.join(transcription.outputDir, transcriptFileName);
          const newOutputPath = path.join(transcription.outputDir, serviceTranscriptFileName);
          await rename(oldOutputPath, newOutputPath);
        }
        transcriptPath = serviceTranscriptPath;
        transcriptFileName = serviceTranscriptFileName;
        console.log(`服务客户相关逐字稿已按美容师/客户命名：${transcriptFileName}`);
      }
    }

    if (![ANALYSIS_TYPE_SERVICE, ANALYSIS_TYPE_DAILY_REVIEW].includes(recordingType)) {
      const rawMaterialArchivePromise = createRawMaterialArchivePromise({
        audioPath,
        transcriptPath,
        audioDate,
        senderName,
        originalStem,
      });
      enqueueRawMaterialArchiveGithubSync(rawMaterialArchivePromise, audioDate, senderName, originalStem);
      await replyText(
        message.message_id,
        '亲爱的，逐字稿已生成，但我暂时无法稳定判断这是“服务客户录音”还是“晚总结录音”。请引用这条消息发送“按服务录音处理”或“按晚总结处理”，我会按您指定的类型重新分析。',
        sender
      );
      return;
    }
    analysisProfile = analysisProfileForType(recordingType);
  }

  const rawMaterialArchivePromise = createRawMaterialArchivePromise({
    audioPath,
    transcriptPath,
    audioDate,
    senderName,
    originalStem,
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
      {
        sync: false,
        archive: false,
        taskContext,
        analysisProfile,
        beauticianName,
        customerName,
        titleDate: reportTitleDate,
      }
    );
    throwIfProcessingTaskExpired(taskContext, 'service_analysis');
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    analysisError = error;
    console.error(`生成${analysisProfile.materialLabel}失败：`, error);
  }

  if (analysisError) {
    throwIfProcessingTaskExpired(taskContext, 'reply_analysis_error');
    await replyText(message.message_id, '亲爱的，分析处理时遇到问题，我已在本地日志里记录错误。', sender);
    return;
  }

  if (!analysisResult) {
    throwIfProcessingTaskExpired(taskContext, 'reply_no_analysis');
    enqueueRawMaterialArchiveGithubSync(rawMaterialArchivePromise, audioDate, senderName, originalStem);
    await replyText(message.message_id, '亲爱的，逐字稿已生成，但分析处理功能暂未启用。', sender);
    return;
  }

  throwIfProcessingTaskExpired(taskContext, 'reply_analysis_complete');
  await replyText(message.message_id, '亲爱的，我已分析处理完成，请您查收', sender);
  try {
    throwIfProcessingTaskExpired(taskContext, 'reply_analysis_image');
    await replyImage(message.message_id, analysisResult.screenshotPath);
  } catch (error) {
    if (isProcessingTaskTimeoutError(error)) throw error;
    console.error(`发送${analysisProfile.materialLabel}截图失败：`, error);
    await replyText(message.message_id, '分析报告截图生成成功，但发送到飞书失败，我已在本地日志里记录错误。', sender);
  }
  console.log(`${analysisProfile.materialLabel}已优先发送到飞书群，GitHub 归档转入后台。`);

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
        audioDate,
        analysisProfile
      );
      console.log(`${analysisProfile.materialLabel}已复制到 GitHub experiments：${analysisArchive.targetDir}`);
    } catch (error) {
      console.error(`复制${analysisProfile.materialLabel}到 GitHub experiments 失败：`, error);
    }

    let profileUpdatePaths = [];
    try {
      const profileUpdate = await updateKnowledgeProfilesFromAnalysis({
        transcriptPath,
        analysisHtmlPath: analysisResult.htmlPath,
        date: audioDate,
        senderName,
        originalStem,
        beauticianName,
        customerName,
        messageId: message.message_id,
        analysisTypeLabel: analysisProfile.label,
      });
      profileUpdatePaths = profileUpdate?.updatedPaths || [];
      if (profileUpdatePaths.length) {
        console.log(`本次画像更新文件：${profileUpdatePaths.map(bl71RelativePath).join('，')}`);
      } else {
        console.log('本次画像更新无新增文件变更。');
      }
    } catch (error) {
      console.error('自动更新美容师画像失败：', error);
    }

    let customerProfileV3Paths = [];
    try {
      const customerProfileV3 = await updateAndPublishCustomerProfileV3({
        transcriptPath,
        date: audioDate,
        beauticianName,
        customerName,
        messageId: message.message_id,
      });
      customerProfileV3Paths = customerProfileV3?.updatedPaths || [];
      if (customerProfileV3Paths.length) {
        console.log(`本次客户 v3 画像文件：${customerProfileV3Paths.map(bl71RelativePath).join('，')}`);
      }
    } catch (error) {
      console.error('自动生成并发布客户 v3 画像失败：', error);
    }

    const githubArtifactPaths = [
      ...(rawMaterialResult?.copiedPaths || []),
      analysisArchive?.copiedHtmlPath,
      analysisArchive?.copiedScreenshotPath,
      ...profileUpdatePaths,
      ...customerProfileV3Paths,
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
      console.log(`逐字稿和${analysisProfile.materialLabel}已后台上传到 GitHub。`);
    } else if (gitResult.committed) {
      console.log(`逐字稿和${analysisProfile.materialLabel}已后台提交到 GitHub 仓库本地分支。`);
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
      analysisTypeOverride: command.analysisTypeOverride || '',
    });
    if (result?.skipped) {
      skipped.push({ ...item, reason: result.reason });
    } else {
      queued.push({ ...item, analysisTypeOverride: command.analysisTypeOverride || '', taskId: result?.id });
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
      analysisTypeOverride: command.analysisTypeOverride || '',
    });
    if (result?.skipped) {
      skipped.push({ ...item, reason: result.reason });
    } else {
      queued.push({ ...item, analysisTypeOverride: command.analysisTypeOverride || '', taskId: result?.id });
    }
  }

  const queuedLines = queued.slice(0, 8).map((item, index) => {
    const analysisTypeText = command.analysisTypeOverride
      ? `（${formatAnalysisTypeLabel(command.analysisTypeOverride)}）`
      : '';
    return `${index + 1}. ${item.sender?.name || '未知'} - ${item.label}${analysisTypeText}`;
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
      force: options.force === true || options.analysisOnly === true,
      sendInitialReply: false,
      replyOnSkip: false,
      analysisTypeOverride: options.analysisTypeOverride || '',
      analysisOnly: options.analysisOnly === true,
    });
    if (result?.skipped) {
      skipped.push({ ...item, reason: result.reason });
    } else {
      queued.push({ ...item, analysisTypeOverride: options.analysisTypeOverride || '', taskId: result?.id });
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
      analysisTypeOverride: command.analysisTypeOverride || '',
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
      const appliedAnalysisTypeOverride = entry.analysisTypeOverride || command.analysisTypeOverride || '';
      const result = await enqueueProcessableMessage(entry.message, entry.sender, entry.kind, {
        force: command.force === true,
        sendInitialReply: false,
        replyOnSkip: false,
        analysisTypeOverride: appliedAnalysisTypeOverride,
      });
      if (result?.skipped) {
        skipped.push({ ...entry, reason: result.reason });
      } else {
        queued.push({ ...entry, analysisTypeOverride: appliedAnalysisTypeOverride, taskId: result?.id });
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
  const content = messageContentOf(message);
  const rawText = String(content.text || '').trim();
  const text = rawText.toLowerCase();
  const mentionsAiCoach = messageMentionsAiCoach(message, rawText);
  const analysisTypeOverride = parseManualAnalysisTypeOverride(rawText);
  const analysisOnly = isAnalysisOnlyProcessCommand(rawText);

  const explicitMessageIds = extractExplicitMessageIds(text);
  if (explicitMessageIds.length && isManualProcessCommand(text)) {
    await processExplicitMessageIdBatchCommand(message, sender, explicitMessageIds, {
      force: isForceProcessCommand(text) || analysisOnly,
      analysisOnly,
      analysisTypeOverride,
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

  const xiaomianAoCommand = mentionsAiCoach ? parseXiaomianAoCommand(rawText) : null;
  if (xiaomianAoCommand) {
    await processXiaomianAoCommand(message, sender, xiaomianAoCommand);
    return;
  }

  if (isManualProcessCommand(text)) {
    const force = isForceProcessCommand(text) || analysisOnly;
    const referencedMessage = await getReferencedProcessableMessage(message);
    if (referencedMessage) {
      console.log(
        `收到手动补处理指令：${message.message_id} -> ${referencedMessage.message.message_id}，类型=${referencedMessage.kind}，原发送人：${referencedMessage.sender?.name || '未知'}`
      );
      await enqueueProcessableMessage(
        referencedMessage.message,
        referencedMessage.sender,
        referencedMessage.kind,
        { force, analysisTypeOverride, analysisOnly }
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
    '我在线。把录音、飞书妙记或文字记录发到这个会话里，或引用一条录音/妙记/文字记录并发送“处理”，我会生成逐字稿、自动判断服务客户录音或晚总结录音，并归档到 GitHub。也可以发送“批量处理最近5条录音”；如果想指定几条，逐条引用录音发送“加入批量”，选完发送“开始处理清单”。需要小棉袄时，请 @AI Coach 发送“帮我写一份徐姐的小棉袄”。',
    sender
  );
}

async function processMessage(data) {
  const message = getMessage(data);
  if (!message?.message_id) {
    console.log('收到无法识别的事件：', JSON.stringify(data));
    return;
  }

  rememberChatForAutoCatchup(message);
  const sender = await resolveSenderName(getSender(data), message);

  if (seenMessageIds.has(message.message_id)) return;
  seenMessageIds.add(message.message_id);

  try {
    if (messageTypeOf(message) === 'text') {
      await processTextMessage(message, sender);
      return;
    }

    const kind = processableMessageKind(message);
    if (kind) {
      await enqueueProcessableMessage(message, sender, kind);
      return;
    }

    if (getAppointmentImageAttachment(message)) {
      const handled = await processAppointmentSheetMessage(message, sender);
      if (handled) return;
    }

    if (!getAttachment(message)) {
      console.log(
        `收到暂不处理消息：${message.message_id}，类型=${messageTypeOf(message) || 'unknown'}，content=${rawMessageContentOf(message).slice(0, 500)}`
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
console.log(`录音分析：${serviceAnalysisEnabled() ? serviceAnalysisProvider() : '未启用'}`);
console.log(`录音类型识别：${recordingTypeDetectionEnabled() ? '启用' : '未启用'}`);
console.log(`画像自动更新：${profileUpdateEnabled() ? '启用' : '未启用'}`);
console.log(`小棉袄按客户生成：${xiaomianAoEnabled() ? '启用，仅 @AI Coach 触发' : '未启用'}`);
console.log(`预约表客情提醒：${appointmentReminderEnabled() ? '启用，图片自动识别' : '未启用'}`);
console.log(`录音处理队列并发数：${processingConcurrency}`);
console.log(`单条录音处理超时：${processingTaskTimeoutMs ? formatDurationMs(processingTaskTimeoutMs) : '关闭'}`);
console.log(`录音处理队列状态文件：${processingQueueStatePath}`);
console.log(`已处理消息账本：${processingCompletedHistoryEnabled() ? processedMessagesStatePath : '未启用'}`);
console.log(`批量处理清单状态文件：${batchSelectionStatePath}`);
console.log(`录音自动补漏扫描：${processingAutoCatchupEnabled() ? `${formatDurationMs(processingAutoCatchupIntervalMs)} 一次` : '未启用'}`);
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

await restoreProcessedMessageHistory();
await restoreProcessingQueue();
await restoreBatchSelections();
await restoreKnownChats();
startPublicFileServerIfNeeded();
startProcessingAutoCatchup();
wsClient.start({ eventDispatcher });
scheduleProcessingQueue();
