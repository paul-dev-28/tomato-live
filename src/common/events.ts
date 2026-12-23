import {redis} from '../redis/index.js';
import {REDIS_KEYS} from '../redis/keys.js';
import {logger} from './logger.js';

export interface OrderTrackEvent{
  type:string;
  order_id:string;
  ts:string;
  [k:string]:unknown;
}

export async function publishOrderEvent(event:OrderTrackEvent){
  const channel=REDIS_KEYS.orderTrackChannel(event.order_id);
  const stream=REDIS_KEYS.orderTrackStream(event.order_id);
  try{
    const base=JSON.stringify(event);
    const streamId=await redis.xadd(stream,'MAXLEN','~','200','*','data',base);
    const payload=streamId?JSON.stringify({...event,sse_id:streamId}):base;
    const pipe=redis.pipeline();
    pipe.expire(stream,3600);
    pipe.publish(channel,payload);
    await pipe.exec();
  }catch(err){
    logger.warn({err,orderId:event.order_id,type:event.type},'failed to publish order event');
  }
}

export async function publishOpsEvent(event:Record<string,unknown>){
  try{
    await redis.publish(REDIS_KEYS.opsEventsChannel,JSON.stringify({ts:new Date().toISOString(),...event}));
  }catch(err){
    logger.warn({err},'failed to publish ops event');
  }
}
