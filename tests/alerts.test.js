import test from 'node:test';
import assert from 'node:assert/strict';
import { buildText, createSender } from '../src/alerts/feishu.js';
import { deliverOne } from '../src/alerts/relay.js';

test('alert identifies the affected metric and exact triggered threshold',()=>{
 const text=buildText({id:2,kind:'firing',payload:{metric:'login',reason:'absolute,drop',evidence:{current:{rate:40,ended:20,success:8,failed:12},baseline:{rate:100,ended:30},rule:{absolute:90,drop:50,windowMinutes:5,baselineMinutes:30},from:1,to:2}}},[{id:'ou_owner',name:'群主'},{id:'ou_chris',name:'Chris'},{id:'ou_owner',name:'群主'}]);
 assert.match(text,/登录成功率异常/);assert.match(text,/低于阈值 90%/);assert.match(text,/下降 60.0%/);assert.match(text,/失败 12/);assert.match(text,/<at user_id="ou_chris">Chris<\/at>/);assert.equal((text.match(/user_id="ou_owner"/g)||[]).length,1);
 assert.doesNotMatch(buildText({kind:'recovered',payload:{metric:'login'}}),/登录成功率异常/);
});

test('sender resolves group owner and mentions configured Chris without pinging everyone',async()=>{
 const calls=[];const fetcher=async(url,options)=>{calls.push({url,options});return{ok:true,json:async()=>url.includes('/auth/')?{code:0,tenant_access_token:'secret',expire:7200}:url.includes('/chats/')?{code:0,data:{owner_id:'ou_owner'}}:{code:0,data:{message_id:'om_test'}}}};
 const send=createSender({appId:'a',appSecret:'s',chatId:'oc_fixed',mentionOwner:true,mentionIDs:['ou_chris'],fetcher});await send({kind:'test',uuid:'u',payload:{}});
 const c=JSON.parse(calls.find(c=>c.url.includes('/messages?')).options.body);const text=JSON.parse(c.content).text;
 assert.match(text,/ou_owner/);assert.match(text,/ou_chris/);assert.doesNotMatch(text,/user_id="all"/);
});

test('alert text contains evidence, and tests cannot masquerade as real incidents',()=>{
 const text=buildText({kind:'test',payload:{metric:'login',password:'never include'}});
 assert.match(text,/测试告警/);assert.doesNotMatch(text,/never include/);
 assert.match(buildText({kind:'firing',payload:{metric:'login',evidence:{current:{rate:70,ended:20},baseline:{rate:100,ended:20},rule:{absolute:90,drop:50},from:1,to:2}}}),/70.0%/);
});
test('sender caches tenant token and uses fixed destination and stable uuid',async()=>{
 const calls=[];const fetcher=async(url,options)=>{calls.push({url,body:JSON.parse(options.body)});return {ok:true,json:async()=>url.includes('/auth/')?{code:0,tenant_access_token:'secret',expire:7200}:{code:0,data:{message_id:'om_test'}}}};
 const send=createSender({appId:'app',appSecret:'secret',chatId:'oc_fixed',fetcher});
 const event={id:1,uuid:'stable',kind:'test',payload:{}};
 assert.equal(await send(event),'om_test');await send(event);
 assert.equal(calls.filter(c=>c.url.includes('/auth/')).length,1);
 for(const c of calls.filter(c=>c.url.includes('/im/'))){assert.equal(c.body.receive_id,'oc_fixed');assert.equal(c.body.uuid,'stable')}
});
test('failed upstream code is not treated as a sent message',async()=>{
 const send=createSender({appId:'a',appSecret:'s',chatId:'oc_fixed',fetcher:async url=>({ok:true,json:async()=>url.includes('/auth/')?{code:0,tenant_access_token:'secret',expire:7200}:{code:230002,msg:'private credential'}})});
 await assert.rejects(send({uuid:'u',kind:'test',payload:{}}),e=>e.code==='FEISHU_230002'&&!e.message.includes('private credential'));
});
test('acknowledges success only after Feishu accepts; ack loss never acknowledges failure',async()=>{
 let ack;const item={id:1,lease:'lease',uuid:'stable',kind:'test',payload:{}};
 await deliverOne({pull:async()=>item,send:async()=> 'om_id',ack:async x=>{ack=x}});
 assert.deepEqual(ack,{id:1,lease:'lease',ok:true,messageId:'om_id'});
 let calls=0;await assert.rejects(deliverOne({pull:async()=>item,send:async()=> 'om_id',ack:async()=>{calls++;throw Error('offline')}}));assert.equal(calls,1);
 await deliverOne({pull:async()=>item,send:async()=>{throw Object.assign(Error('private'),{code:'FEISHU_999'})},ack:async x=>{ack=x}});
 assert.equal(ack.ok,false);assert.equal(ack.errorCode,'FEISHU_999');assert.doesNotMatch(JSON.stringify(ack),/private/);
});
