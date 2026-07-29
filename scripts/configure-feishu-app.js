import 'dotenv/config';

import * as Lark from '@larksuiteoapi/node-sdk';

const appId = process.env.FEISHU_APP_ID;

if (!appId) {
  console.error('缺少 FEISHU_APP_ID，请先配置 .env。');
  process.exit(1);
}

console.log('准备打开飞书应用配置确认页。');
console.log('确认后会给当前应用添加消息、云空间上传和飞书妙记权限。');

const result = await Lark.registerApp({
  appId,
  source: 'feishu-ai-coach',
  addons: {
    preset: true,
    scopes: {
      tenant: [
        'im:message',
        'im:resource',
        'im:message.group_at_msg:readonly',
        'im:message.group_msg:readonly',
        'im:chat.members:read',
        'contact:user.base:readonly',
        'docx:document:readonly',
      ],
      user: [
        'drive:file:upload',
        'drive:drive.metadata:readonly',
        'minutes:minutes.upload:write',
        'minutes:minutes.basic:read',
        'minutes:minutes.artifacts:read',
      ],
    },
    events: {
      items: {
        tenant: ['im.message.receive_v1'],
      },
    },
  },
  onQRCodeReady(info) {
    console.log('\n请用飞书打开/扫码下面这个链接完成授权：');
    console.log(info.url);
    console.log(`\n链接约 ${Math.floor(info.expireIn / 60)} 分钟后过期。`);
  },
  onStatusChange(info) {
    console.log('配置状态：', info.status);
  },
});

console.log('飞书应用配置完成。');
console.log(`App ID: ${result.client_id}`);
