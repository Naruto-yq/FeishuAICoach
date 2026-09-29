import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {readFileSync} from 'node:fs';

const source=readFileSync(new URL('../public/alerts/app.js',import.meta.url),'utf8');
const settle=()=>new Promise(resolve=>setImmediate(resolve));
async function page({role='owner',token='test-token',failSubmit=false}={}){
 const nodes=new Map(),storage=new Map(token?[['bl71-beauty-admin-token',token]]:[]),calls=[];
 const get=id=>{if(!nodes.has(id))nodes.set(id,{textContent:'',innerHTML:'',hidden:false,disabled:false});return nodes.get(id)};
 let sent=false,fail=failSubmit;
 vm.runInNewContext(source,{document:{getElementById:get},localStorage:{getItem:k=>storage.get(k)},sessionStorage:{getItem:k=>storage.get(k),setItem:(k,v)=>storage.set(k,v),removeItem:k=>storage.delete(k)},crypto:{randomUUID:()=> 'unique-test-request-id'},setInterval:()=>1,clearInterval(){},AbortSignal,fetch:async(url,options)=>{
  calls.push({url,body:JSON.parse(options.body),headers:options.headers});
  if(url.endsWith('/test')&&fail){fail=false;throw Error('network')}
  let data=url.endsWith('/session')?{user:{role}}:url.endsWith('/status')?{configured:true,items:calls.some(c=>c.url.endsWith('/test'))?[{id:7,kind:'test',status:sent?'sent':'pending',createdAt:1,sentAt:sent?2:0,attempts:sent?1:0}]:[]}:{id:7};
  return {ok:true,status:200,json:async()=>({ok:true,data})};
 }});
 await settle();return {get,calls,storage,markSent(){sent=true}};
}
test('test page requires an existing privileged session',async()=>{
 const anonymous=await page({token:''});assert.equal(anonymous.calls.length,0);assert.match(anonymous.get('auth').innerHTML,/登录后台/);
 const manager=await page({role:'manager'});assert.equal(manager.calls.length,1);assert.match(manager.get('auth').textContent,/仅限管理员/);
});
test('test page submits fixed request, waits for receipt and enables another test',async()=>{
 const p=await page();await p.get('send').onclick();assert.equal(p.get('send').disabled,true);
 const request=p.calls.find(c=>c.url.endsWith('/test'));assert.deepEqual(request.body,{requestId:'unique-test-request-id'});assert.equal(request.headers['X-Beauty-Client'],'admin-portal');
 p.markSent();await p.get('refresh').onclick();assert.equal(p.get('send').disabled,false);assert.match(p.get('feedback').textContent,/已发送/);assert.equal(p.storage.has('bl71-alert-test-request'),false);
});
test('uncertain network result preserves idempotency key on retry',async()=>{
 const p=await page({failSubmit:true});await p.get('send').onclick();assert.equal(p.get('send').disabled,false);await p.get('send').onclick();const calls=p.calls.filter(c=>c.url.endsWith('/test'));assert.equal(calls.length,2);assert.equal(calls[0].body.requestId,calls[1].body.requestId);
});
test('another portal tab logout prevents reuse of the cached credential',async()=>{
 const p=await page();const count=p.calls.length;p.storage.delete('bl71-beauty-admin-token');await p.get('refresh').onclick();assert.equal(p.calls.length,count);assert.equal(p.get('send').disabled,true);assert.match(p.get('auth').innerHTML,/登录后台/);
});
