import dotenv from 'dotenv';
import { readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, '..');
const envPath = path.join(rootDir, '.env');
dotenv.config({ path: envPath });

const {
  FEISHU_APP_ID,
  FEISHU_APP_SECRET,
  FEISHU_OPEN_BASE_URL = 'https://open.feishu.cn',
  FEISHU_ACCOUNTS_BASE_URL = 'https://accounts.feishu.cn',
} = process.env;

const scopes = [
  'offline_access',
  'drive:file:upload',
  'drive:drive.metadata:readonly',
  'minutes:minutes.upload:write',
  'minutes:minutes.basic:read',
  'minutes:minutes.artifacts:read',
];

if (!FEISHU_APP_ID || !FEISHU_APP_SECRET) {
  console.error('缺少 FEISHU_APP_ID 或 FEISHU_APP_SECRET，请先配置 .env。');
  process.exit(1);
}

function apiUrl(base, apiPath) {
  return `${String(base).replace(/\/+$/, '')}${apiPath}`;
}

async function readJsonResponse(resp, label) {
  const text = await resp.text();
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {
    throw new Error(`${label} 返回不是 JSON：HTTP ${resp.status} ${text.slice(0, 300)}`);
  }
  if (!resp.ok || json.error || (json.code && Number(json.code) !== 0)) {
    throw new Error(`${label} 失败：HTTP ${resp.status} ${text.slice(0, 500)}`);
  }
  return json;
}

async function requestDeviceAuthorization() {
  const form = new URLSearchParams({
    client_id: FEISHU_APP_ID,
    scope: scopes.join(' '),
  });
  const basicAuth = Buffer.from(`${FEISHU_APP_ID}:${FEISHU_APP_SECRET}`).toString('base64');
  const resp = await fetch(apiUrl(FEISHU_ACCOUNTS_BASE_URL, '/oauth/v1/device_authorization'), {
    method: 'POST',
    headers: {
      Authorization: `Basic ${basicAuth}`,
      'Content-Type': 'application/x-www-form-urlencoded',
    },
    body: form,
  });
  return readJsonResponse(resp, '飞书设备码授权初始化');
}

async function pollDeviceToken(deviceCode, intervalSeconds, expiresInSeconds) {
  const deadline = Date.now() + Math.max(60, expiresInSeconds || 240) * 1000;
  let interval = Math.max(1, intervalSeconds || 5);

  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, interval * 1000));
    const form = new URLSearchParams({
      grant_type: 'urn:ietf:params:oauth:grant-type:device_code',
      device_code: deviceCode,
      client_id: FEISHU_APP_ID,
      client_secret: FEISHU_APP_SECRET,
    });
    const resp = await fetch(apiUrl(FEISHU_OPEN_BASE_URL, '/open-apis/authen/v2/oauth/token'), {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: form,
    });
    const text = await resp.text();
    const json = JSON.parse(text);

    if (json.access_token) return json;
    if (json.error === 'authorization_pending') {
      process.stdout.write('.');
      continue;
    }
    if (json.error === 'slow_down') {
      interval = Math.min(interval + 5, 60);
      process.stdout.write('.');
      continue;
    }
    throw new Error(`飞书用户授权失败：HTTP ${resp.status} ${text.slice(0, 500)}`);
  }

  throw new Error('飞书用户授权超时，请重新运行脚本。');
}

async function fetchUserInfo(accessToken) {
  const resp = await fetch(apiUrl(FEISHU_OPEN_BASE_URL, '/open-apis/authen/v1/user_info'), {
    headers: { Authorization: `Bearer ${accessToken}` },
  });
  const json = await readJsonResponse(resp, '读取飞书授权用户信息');
  return json.data || {};
}

async function upsertEnvValue(key, value) {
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
}

const device = await requestDeviceAuthorization();
console.log('\n请用飞书打开下面链接完成授权：');
console.log(device.verification_uri_complete || device.verification_uri);
if (device.user_code) {
  console.log(`\n授权码：${device.user_code}`);
}
console.log('\n等待授权中，完成后脚本会自动写入 .env。');

const token = await pollDeviceToken(device.device_code, device.interval, device.expires_in);
if (!token.refresh_token) {
  throw new Error('授权成功但没有返回 refresh_token，请确认授权范围包含 offline_access。');
}

await upsertEnvValue('FEISHU_MINUTES_REFRESH_TOKEN', token.refresh_token);

try {
  const user = await fetchUserInfo(token.access_token);
  if (user.open_id) await upsertEnvValue('FEISHU_MINUTES_AUTH_USER_OPEN_ID', user.open_id);
  if (user.name) await upsertEnvValue('FEISHU_MINUTES_AUTH_USER_NAME', user.name);
  console.log(`\n授权成功：${user.name || '未知用户'} (${user.open_id || 'no-open-id'})`);
} catch (error) {
  console.log(`\n授权成功，但读取用户信息失败：${error.message}`);
}

console.log('FEISHU_MINUTES_REFRESH_TOKEN 已写入 .env。现在可以重启机器人。');
