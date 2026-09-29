// Intentionally only pipe stdout directly into SSH configure-alerts.py; never log it.
import {readFileSync} from 'node:fs';
import {parse} from 'dotenv';
const values=parse(readFileSync('.env'));
const selected={FEISHU_APP_ID:values.FEISHU_APP_ID,FEISHU_APP_SECRET:values.FEISHU_APP_SECRET};
if(values.FEISHU_ALERT_MENTION_IDS)selected.FEISHU_ALERT_MENTION_IDS=values.FEISHU_ALERT_MENTION_IDS;
if(!selected.FEISHU_APP_ID||!selected.FEISHU_APP_SECRET)throw Error('Missing Feishu application credentials');
process.stdout.write(JSON.stringify(selected));
