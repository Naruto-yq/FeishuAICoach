import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {createSender} from './alerts/feishu.js';
import {deliverOne} from './alerts/relay.js';

const {FEISHU_APP_ID,FEISHU_APP_SECRET,ALERT_CHAT_ID,BEAUTY_ALERT_RELAY_SECRET}=process.env;
if(!FEISHU_APP_ID||!FEISHU_APP_SECRET||!/^oc_[a-zA-Z0-9]+$/.test(ALERT_CHAT_ID||'')||(BEAUTY_ALERT_RELAY_SECRET||'').length<32)throw Error('Missing protected alert configuration');
const base=process.env.BEAUTY_ALERT_API_BASE||'http://127.0.0.1:3220/api/beauty/v1';
const url=new URL(base);if(url.hostname!=='127.0.0.1'||url.protocol!=='http:')throw Error('Alert relay must use the local CRM API');
async function api(path,data={}) {
 const r=await fetch(base+path,{method:'POST',headers:{'content-type':'application/json',Authorization:'Bearer '+BEAUTY_ALERT_RELAY_SECRET},body:JSON.stringify(data),signal:AbortSignal.timeout(10000)});
 const b=await r.json();if(!r.ok||!b.ok)throw Error('CRM_RELAY_'+r.status);return b.data;
}
const send=createSender({appId:FEISHU_APP_ID,appSecret:FEISHU_APP_SECRET,chatId:ALERT_CHAT_ID,mentionOwner:true,mentionIDs:(process.env.FEISHU_ALERT_MENTION_IDS||'').split(',').map(s=>s.trim()).filter(Boolean)});
let busy=false,stopping=false,lastPoll=0,lastError=false;
async function tick(){if(busy||stopping)return;busy=true;try{for(let n=0;n<10&&!stopping;n++){const processed=await deliverOne({pull:async()=>{const b=await api('/internal/monitor/notifications/pull');lastPoll=Date.now();return b.item},send,ack:async b=>{await api('/internal/monitor/notifications/ack',b);console.log(JSON.stringify({event:'alert_delivery',id:b.id,ok:b.ok,errorCode:b.errorCode||''}))}});if(!processed)break}lastError=false}catch{lastError=true;console.warn('Alert relay temporarily unavailable; durable queue will retry')}finally{busy=false}}
const assets=new Map([['/beauty/admin/alert-test',['index.html','text/html; charset=utf-8']],['/beauty/admin/alert-test/assets/app.js',['app.js','application/javascript; charset=utf-8']],['/beauty/admin/alert-test/assets/styles.css',['styles.css','text/css; charset=utf-8']]]);
const server=createServer(async(req,res)=>{
 const path=new URL(req.url,'http://127.0.0.1').pathname;
 if(req.method!=='GET'){res.writeHead(405);res.end();return}
 if(path==='/health'){res.writeHead(200,{'content-type':'application/json'});res.end(JSON.stringify({ok:true,lastPoll,lastError}));return}
 const asset=assets.get(path);if(!asset){res.writeHead(404);res.end();return}
 try{const bytes=await readFile(fileURLToPath(new URL('../public/alerts/'+asset[0],import.meta.url)));res.writeHead(200,{'content-type':asset[1],'cache-control':'no-store','x-content-type-options':'nosniff','content-security-policy':"default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'",'referrer-policy':'same-origin'});res.end(bytes)}catch{res.writeHead(500);res.end('Unavailable')}
});
server.listen(Number(process.env.ALERT_PORT||3235),'127.0.0.1',()=>console.log('Feishu alert service listening on loopback'));
const timer=setInterval(tick,15000);tick();
for(const name of ['SIGTERM','SIGINT'])process.on(name,()=>{stopping=true;clearInterval(timer);server.close();const wait=setInterval(()=>{if(!busy){clearInterval(wait);process.exit(0)}},100);setTimeout(()=>process.exit(0),40000).unref()});
