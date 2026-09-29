const ORIGIN = 'https://open.feishu.cn/open-apis';
const names = {'server.request':'服务端请求','miniapp.request':'小程序请求',login:'登录',upload:'音频上传',care:'小棉袄生成',transcribe:'转写',analyze:'分析与画像',recording:'后台处理',checkout:'消费提交'};
const rate = n => typeof n === 'number' && Number.isFinite(n) ? n.toFixed(1)+'%' : '无足够样本';
const stamp = n => typeof n === 'number' ? new Date(n).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}) : '未提供';
export function buildText(item, mentions=[]) {
 const p=item.payload||{};
 const seen=new Set();const at=mentions.filter(m=>/^ou_[a-zA-Z0-9_-]+$/.test(m.id)&&!seen.has(m.id)&&seen.add(m.id)).map(m=>`<at user_id="${m.id}">${String(m.name||'值班成员').replace(/[<>&"]/g,'')}</at>`).join(' ');
 if(item.kind==='test')return `【测试告警 · BL71 Beauty】\n${at}\n这是一条管理员主动发送的通道测试，不代表线上发生故障。\n时间：${stamp(p.at)}（北京时间）\n通知编号：${item.id||'测试'}\n监控看板：https://juanjuanshare.vip/beauty/admin/monitor`;
 const e=p.evidence||{},c=e.current||{},b=e.baseline||{},r=e.rule||{};
 const metric=(names[p.metric]||'业务流程')+'成功率', recovered=item.kind==='recovered';
 const relative=typeof c.rate==='number'&&typeof b.rate==='number'&&b.rate>0?rate((b.rate-c.rate)/b.rate*100):'无法计算';
 const reason=String(p.reason||'').split(',').map(x=>({absolute:`${metric} ${rate(c.rate)}，低于阈值 ${r.absolute}%`,drop:`${metric}从 ${rate(b.rate)} 降到 ${rate(c.rate)}，相对下降 ${relative}（阈值 ${r.drop}%）`}[x])).filter(Boolean).join('；');
 return [`【${recovered?'告警恢复':'线上告警'}｜${metric}${recovered?'':'异常'}】`,at,`范围：全部门店 · 最近 ${Number(r.windowMinutes)||5} 分钟`, `当前${metric}：${rate(c.rate)}（成功 ${Number(c.success)||0} / 失败 ${Number(c.failed)||0} / 已结束 ${Number(c.ended)||0}）`,`对比 ${Number(r.baselineMinutes)||30} 分钟前同长度窗口：${rate(b.rate)}（已结束 ${Number(b.ended)||0} 次）`,recovered?'恢复说明：当前样本量满足要求，成功率已不再触发告警规则。':`触发原因：${reason||metric+'触发监控规则，请查看看板。'}`,`统计窗口：${stamp(e.from)} — ${stamp(e.to)}（北京时间）`,...(!recovered?['排查入口：监控看板查看该流程，结合请求日志定位失败原因。']:[]),`通知编号：${item.id}`,`监控看板：https://juanjuanshare.vip/beauty/admin/monitor`].filter(Boolean).join('\n');
}

export function createSender({appId,appSecret,chatId,mentionOwner=false,mentionIDs=[],fetcher=fetch,now=Date.now}) {
 if(mentionIDs.some(id=>!/^ou_[a-zA-Z0-9_-]+$/.test(id)))throw Error('Invalid alert mention open_id');
 let token='',expires=0;
 let owner='',ownerExpires=0;
 async function post(path,data,bearer) {
  let response;try{response=await fetcher(ORIGIN+path,{method:data===undefined?'GET':'POST',headers:{'content-type':'application/json',...(bearer?{Authorization:'Bearer '+bearer}:{})},...(data===undefined?{}:{body:JSON.stringify(data)}),signal:AbortSignal.timeout(12000)})}catch{throw Object.assign(Error('飞书连接失败'),{code:'FEISHU_NETWORK'})}
  let body;try{body=await response.json()}catch{throw Object.assign(Error('飞书响应无效'),{code:'FEISHU_RESPONSE'})}
  if(!response.ok||body.code!==0){const code='FEISHU_'+(Number.isInteger(body.code)?body.code:'HTTP');if([99991661,99991663,99991664,99991668].includes(body.code)){token='';expires=0}throw Object.assign(Error(code),{code})}
  return body;
 }
 return async item=>{
  if(!token||now()>=expires){const b=await post('/auth/v3/tenant_access_token/internal',{app_id:appId,app_secret:appSecret});if(!b.tenant_access_token)throw Object.assign(Error('飞书凭证响应无效'),{code:'FEISHU_AUTH'});token=b.tenant_access_token;expires=now()+Math.max(30,(Number(b.expire)||7200)-120)*1000}
  if(mentionOwner&&(!owner||now()>=ownerExpires)){const group=await post('/im/v1/chats/'+encodeURIComponent(chatId)+'?user_id_type=open_id',undefined,token);if(!/^ou_[a-zA-Z0-9_-]+$/.test(group.data?.owner_id||''))throw Object.assign(Error('群主身份未确认'),{code:'FEISHU_OWNER_UNKNOWN'});owner=group.data.owner_id;ownerExpires=now()+10*60000}
  const mentions=[...(mentionOwner?[{id:owner,name:'群主'}]:[]),...mentionIDs.map(id=>({id,name:'Chris'}))];
  const b=await post('/im/v1/messages?receive_id_type=chat_id',{receive_id:chatId,msg_type:'text',content:JSON.stringify({text:buildText(item,mentions)}),uuid:item.uuid},token);
  if(!/^om_[a-zA-Z0-9_-]+$/.test(b.data?.message_id||''))throw Object.assign(Error('未收到消息回执'),{code:'FEISHU_NO_RECEIPT'});
  return b.data.message_id;
 };
}
