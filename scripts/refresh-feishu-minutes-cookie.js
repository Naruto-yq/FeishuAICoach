import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import { copyFile, readFile, unlink, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, '..');
const envPath = path.join(rootDir, '.env');
const chromeRoot = path.join(os.homedir(), 'Library/Application Support/Google/Chrome');
const optional = process.argv.includes('--optional');

function run(command, args, options = {}) {
  return execFileSync(command, args, {
    encoding: options.encoding || 'utf8',
    stdio: options.stdio || ['ignore', 'pipe', 'pipe'],
  });
}

async function upsertEnvValue(key, value) {
  const raw = await readFile(envPath, 'utf8');
  const lines = raw.split(/\n/);
  let found = false;
  const nextLines = [];
  for (const line of lines) {
    if (line.startsWith(`${key}=`)) {
      if (!found) {
        found = true;
        nextLines.push(`${key}=${value}`);
      }
      continue;
    }
    nextLines.push(line);
  }
  if (!found) {
    if (nextLines.at(-1) !== '') nextLines.push('');
    nextLines.push(`${key}=${value}`);
  }
  await writeFile(envPath, nextLines.join('\n'), 'utf8');
}

function chromeSafeStorageKey() {
  const password = run('security', ['find-generic-password', '-w', '-s', 'Chrome Safe Storage']).trim();
  if (!password) throw new Error('无法从 macOS Keychain 读取 Chrome Safe Storage。');
  return crypto.pbkdf2Sync(password, 'saltysalt', 1003, 16, 'sha1');
}

function decryptCookieValue(row, key) {
  if (row.value) return row.value;

  const encrypted = Buffer.from(row.encrypted_value_hex || '', 'hex');
  if (!encrypted.length) return '';
  if (encrypted.subarray(0, 3).toString() !== 'v10') return '';

  const decipher = crypto.createDecipheriv('aes-128-cbc', key, Buffer.alloc(16, ' '));
  const decrypted = Buffer.concat([decipher.update(encrypted.subarray(3)), decipher.final()]);
  const hostHash = crypto.createHash('sha256').update(row.host_key).digest();
  if (decrypted.length > 32 && decrypted.subarray(0, 32).equals(hostHash)) {
    return decrypted.subarray(32).toString('utf8');
  }
  return decrypted.toString('utf8');
}

async function readCookiesDb(dbPath) {
  const tmpPath = run('mktemp', ['/tmp/chrome-cookies.XXXXXX']).trim();
  try {
    await copyFile(dbPath, tmpPath);
    const sql = [
      'select host_key,name,value,hex(encrypted_value) as encrypted_value_hex',
      'from cookies',
      "where host_key like '%feishu.cn%'",
      'order by host_key,name',
    ].join(' ');
    const raw = run('sqlite3', ['-json', tmpPath, sql]);
    return JSON.parse(raw || '[]');
  } finally {
    await unlink(tmpPath).catch(() => {});
  }
}

function isUsefulHost(hostKey) {
  return [
    '.feishu.cn',
    'feishu.cn',
    'accounts.feishu.cn',
    'meetings.feishu.cn',
    'internal-api-space.feishu.cn',
  ].includes(hostKey);
}

function isSafeCookieValue(value) {
  const text = String(value || '');
  if (!text) return false;
  if (/[\x00-\x1f\x7f;]/.test(text)) return false;
  if (text.includes('\uFFFD')) return false;
  return true;
}

function buildCookieHeader(rows, key) {
  const values = new Map();

  for (const row of rows) {
    if (!isUsefulHost(row.host_key)) continue;
    let value = '';
    try {
      value = decryptCookieValue(row, key);
    } catch {
      continue;
    }
    if (!isSafeCookieValue(value)) continue;
    values.set(row.name, value);
  }

  return [...values.entries()].map(([name, value]) => `${name}=${value}`).join('; ');
}

async function findBestChromeProfileCookie() {
  const localStatePath = path.join(chromeRoot, 'Local State');
  const localState = JSON.parse(await readFile(localStatePath, 'utf8'));
  const profiles = Object.keys(localState.profile?.info_cache || {});
  const key = chromeSafeStorageKey();
  let best = null;

  for (const profile of profiles) {
    const dbPath = path.join(chromeRoot, profile, 'Cookies');
    let rows = [];
    try {
      rows = await readCookiesDb(dbPath);
    } catch {
      continue;
    }

    const cookie = buildCookieHeader(rows, key);
    const score = [
      cookie.includes('bv_csrf_token=') ? 1000 : 0,
      cookie.includes('session=') || cookie.includes('sl_session=') ? 500 : 0,
      cookie.length,
    ].reduce((sum, value) => sum + value, 0);

    if (!best || score > best.score) {
      best = {
        profile,
        cookie,
        score,
        count: rows.length,
      };
    }
  }

  if (!best?.cookie || !best.cookie.includes('bv_csrf_token=')) {
    throw new Error('没有在 Chrome Profile 中找到包含 bv_csrf_token 的飞书妙记 Cookie。请先在 Chrome 登录飞书妙记。');
  }
  if (!best.cookie.includes('session=') && !best.cookie.includes('sl_session=')) {
    throw new Error('找到飞书 Cookie，但缺少登录态 session/sl_session。请先在 Chrome 登录飞书妙记。');
  }

  return best;
}

try {
  const result = await findBestChromeProfileCookie();
  await upsertEnvValue('FEISHU_MINUTES_WEB_COOKIE', result.cookie);
  console.log(
    `FEISHU_MINUTES_WEB_COOKIE 已从 Chrome ${result.profile} 自动更新，cookies=${result.count}，length=${result.cookie.length}。`
  );
} catch (error) {
  if (optional) {
    console.warn(`自动更新 FEISHU_MINUTES_WEB_COOKIE 跳过：${error.message}`);
    process.exit(0);
  }
  console.error(error.message);
  process.exit(1);
}
