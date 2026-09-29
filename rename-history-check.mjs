import fs from 'fs';
import path from 'path';

const repo = '/Users/qin.yu/Documents/mine/myGithub/BL71AIBeauty/BL71_AI4Beauty';
const shouldApply = process.argv.includes('--apply');
const customerByTimestamp = {
  '2026-07-22-14-16-00': '客户名未知',
  '2026-07-22-15-42-00': '胡雪',
  '2026-07-22-15-43-00': '雪丽',
  '2026-07-24-12-10-54': '于姐',
  '2026-07-24-13-18-00': '徐芳',
  '2026-07-25-14-29-52': '客户名未知',
  '2026-07-25-14-32-12': '慧斌',
  '2026-07-25-14-36-16': '春春',
  '2026-07-25-14-41-44': '客户名未知',
  '2026-07-25-14-45-22': '胡姐',
  '2026-07-25-14-45-27': '胡姐',
  '2026-07-25-14-45-48': '客户名未知',
  '2026-07-25-14-46-03': '客户名未知',
  '2026-07-25-14-46-08': '客户名未知',
  '2026-07-25-14-46-39': '客户名未知',
  '2026-07-25-14-46-52': '客户名未知',
  '2026-07-25-14-47-21': '明姐',
  '2026-07-25-14-47-42': '客户名未知',
  '2026-07-25-14-47-55': '春春',
  '2026-07-25-14-48-21': '芳姐',
  '2026-07-25-14-48-37': '慧斌',
  '2026-07-25-14-48-55': '慧斌',
  '2026-07-25-14-59-23': '客户名未知',
  '2026-07-25-16-44-49': '客户名未知',
  '2026-07-25-16-46-02': '明姐',
  '2026-07-25-16-46-31': '客户名未知',
  '2026-07-25-16-46-37': '客户名未知',
  '2026-07-25-16-47-10': '客户名未知',
  '2026-07-25-16-47-20': '客户名未知',
  '2026-07-25-16-49-04': '客户名未知',
  '2026-07-25-16-49-38': '客户名未知',
  '2026-07-25-16-49-43': '客户名未知',
  '2026-07-25-16-50-05': '于姐',
  '2026-07-25-16-50-35': '客户名未知',
  '2026-07-25-16-50-50': '客户名未知',
  '2026-07-25-22-06-55': '客户名未知',
  '2026-07-25-22-07-10': '客户名未知',
  '2026-07-28-19-56-19': '客户名未知',
  '2026-07-28-19-56-34': '客户名未知',
  '2026-07-28-19-56-48': '客户名未知',
  '2026-07-28-19-57-21': '客户名未知',
  '2026-07-28-21-57-17': '客户名未知',
  '2026-07-28-21-58-14': '小薇',
  '2026-07-29-21-56-05': '客户名未知',
  '2026-07-29-22-21-51': '黄姐',
  '2026-07-30-20-59-49': '李晶',
  '2026-07-30-22-34-59': '李闻文'
};

function walk(dir) {
  const out = [];
  for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, ent.name);
    if (ent.isDirectory()) out.push(...walk(p));
    else out.push(p);
  }
  return out;
}

function cleanLabel(label, customer) {
  const idx = label.indexOf(customer);
  if (idx >= 0) {
    const before = label.slice(0, idx);
    const after = label.slice(idx + customer.length).replace(/^[._-]+/, '');
    if (!before || /[._-]$/.test(before)) return after || '原录音';
  }
  return label;
}

function buildTarget(file, kind) {
  const base = path.basename(file);
  const suffix = kind === 'transcript'
    ? '-逐字稿.txt'
    : '-美容师服务分析报告.' + (base.endsWith('.html') ? 'html' : 'jpg');
  const re = kind === 'transcript'
    ? /^(\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2})-(.+?)-(.+)-逐字稿\.txt$/
    : /^(\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2})-(.+?)-(.+)-美容师服务分析报告\.(?:html|jpg)$/;
  const m = base.match(re);
  if (!m) return null;
  const timestamp = m[1];
  const beautician = m[2];
  const label = m[3];
  const customer = customerByTimestamp[timestamp] || '客户名未知';
  const cleaned = cleanLabel(label, customer).replace(/^-+|-+$/g, '') || '原录音';
  const targetName = timestamp + '-' + beautician + '-' + customer + '-' + cleaned + suffix;
  return { oldPath: file, newPath: path.join(path.dirname(file), targetName), timestamp, beautician, customer };
}

const files = [];
for (const p of walk(path.join(repo, 'raw_material'))) {
  if (p.endsWith('-逐字稿.txt') && p.includes('录音+逐字稿')) files.push([p, 'transcript']);
}
for (const p of walk(path.join(repo, 'experiments'))) {
  if (/-美容师服务分析报告\.(html|jpg)$/.test(path.basename(p)) && p.includes('美容师服务分析')) files.push([p, 'report']);
}

const plan = files.map(([file, kind]) => buildTarget(file, kind)).filter(Boolean);
const changes = plan.filter((x) => x.oldPath !== x.newPath);
const targets = new Map();
const collisions = [];
for (const x of plan) {
  const previous = targets.get(x.newPath);
  if (previous && previous.oldPath !== x.oldPath) collisions.push([previous.oldPath, x.oldPath, x.newPath]);
  targets.set(x.newPath, x);
}
for (const x of changes) {
  if (fs.existsSync(x.newPath) && !plan.some((y) => y.oldPath === x.newPath)) collisions.push([x.oldPath, 'existing', x.newPath]);
}

const summary = {
  filesFound: files.length,
  changes: changes.length,
  transcripts: changes.filter((x) => x.oldPath.includes('/raw_material/')).length,
  reports: changes.filter((x) => x.oldPath.includes('/experiments/')).length,
  unchanged: plan.length - changes.length,
  collisions,
  sample: changes.slice(0, 15).map((x) => ({
    from: path.relative(repo, x.oldPath),
    to: path.relative(repo, x.newPath),
    customer: x.customer
  }))
};

console.log(JSON.stringify(summary, null, 2));

if (collisions.length) {
  process.exitCode = 1;
}

if (shouldApply) {
  if (collisions.length) {
    throw new Error('发现重名冲突，已停止执行。');
  }
  const tempMoves = changes.map((x, index) => {
    const tempPath = path.join(
      path.dirname(x.oldPath),
      `.rename-tmp-${Date.now()}-${index}-${path.basename(x.oldPath)}`
    );
    return { ...x, tempPath };
  });
  for (const move of tempMoves) {
    fs.renameSync(move.oldPath, move.tempPath);
  }
  for (const move of tempMoves) {
    fs.renameSync(move.tempPath, move.newPath);
  }
  console.log(`已完成改名：${tempMoves.length} 个文件。`);
}
