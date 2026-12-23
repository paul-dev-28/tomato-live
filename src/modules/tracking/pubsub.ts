import {redisSub} from '../../redis/index.js';
import {logger} from '../../common/logger.js';

type Listener=(payload:string)=>void;

const channels=new Map<string,Set<Listener>>();
let attached=false;

function ensureAttached(){
  if(attached)return;
  attached=true;
  redisSub.on('message',(channel,message)=>{
    const set=channels.get(channel);
    if(!set)return;
    for(const fn of set){
      try{
        fn(message);
      }catch(err){
        logger.warn({err,channel},'pubsub listener error');
      }
    }
  });
}

export async function subscribeChannel(channel:string,fn:Listener):Promise<()=>void>{
  ensureAttached();
  let set=channels.get(channel);
  const isFirst=!set;
  if(!set){
    set=new Set();
    channels.set(channel,set);
  }
  set.add(fn);
  if(isFirst){
    try{
      await redisSub.subscribe(channel);
    }catch(err){
      set.delete(fn);
      if(set.size===0)channels.delete(channel);
      throw err;
    }
  }
  let closed=false;
  return()=>{
    if(closed)return;
    closed=true;
    const cur=channels.get(channel);
    if(!cur)return;
    cur.delete(fn);
    if(cur.size===0){
      channels.delete(channel);
      void redisSub.unsubscribe(channel).catch(err=>{
        logger.warn({err,channel},'pubsub unsubscribe error');
      });
    }
  };
}
