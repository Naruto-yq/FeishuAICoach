export async function deliverOne({pull,send,ack}) {
 const item=await pull();if(!item)return false;
 let messageId;
 try {messageId=await send(item)}catch(error){
  const code=/^[A-Z0-9_]{1,64}$/.test(error.code||'')?error.code:'DELIVERY_FAILED';
  await ack({id:item.id,lease:item.lease,ok:false,errorCode:code});return true;
 }
 // ACK loss is ambiguous: let the lease expire and reuse the same provider uuid.
 await ack({id:item.id,lease:item.lease,ok:true,messageId});return true;
}
