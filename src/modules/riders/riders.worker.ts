import {env} from '../../config/env.js';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {logger} from '../../common/logger.js';
import {publishOpsEvent,publishOrderEvent} from '../../common/events.js';

const EVICT_LUA=`
local score=tonumber(redis.call('ZSCORE',KEYS[1],ARGV[2]))
if score and score<=tonumber(ARGV[1]) then
  redis.call('ZREM',KEYS[1],ARGV[2])
  redis.call('ZREM',KEYS[2],ARGV[2])
  redis.call('HSET',KEYS[3],'status','OFFLINE')
  return 1
end
return 0
`;

export async function sweepOfflineRiders(){
  const cutoffMs=Date.now()-env.RIDER_OFFLINE_SEC*1000;
  const staleIds=await redis.zrangebyscore(REDIS_KEYS.ridersHeartbeat,'-inf',cutoffMs,'LIMIT',0,500);
  if(staleIds.length===0)return 0;

  const evicted:string[]=[];
  for(const id of staleIds){
    const res=await redis.eval(EVICT_LUA,3,REDIS_KEYS.ridersHeartbeat,REDIS_KEYS.ridersGeo,REDIS_KEYS.riderMeta(id),cutoffMs,id);
    if(Number(res)===1)evicted.push(id);
  }
  if(evicted.length===0)return 0;

  await pool.query(
    'UPDATE riders SET is_online=FALSE WHERE id=ANY($1::uuid[]) AND (last_seen_at IS NULL OR last_seen_at<=to_timestamp($2/1000.0))',
    [evicted,cutoffMs],
  );

  const ordRes=await pool.query<{id:string;rider_id:string;status:string}>(
    `SELECT id,rider_id,status FROM orders WHERE rider_id=ANY($1::uuid[]) AND status IN('READY','PICKED_UP')`,
    [evicted],
  );
  const ts=new Date().toISOString();
  for(const ord of ordRes.rows){
    await publishOrderEvent({
      type:'rider_offline',
      order_id:ord.id,
      rider_id:ord.rider_id,
      status:ord.status,
      ts,
    });
  }
  for(const id of evicted){
    await publishOpsEvent({type:'RIDER_OFFLINE',rider_id:id});
  }
  logger.info({count:evicted.length},'swept offline riders');
  return evicted.length;
}

export async function flushDirtyLocations(){
  const raw=await redis.spop(REDIS_KEYS.ridersDirty,500) as unknown as string[]|string|null;
  const ids=Array.isArray(raw)?raw:(raw?[raw]:[]);
  if(ids.length===0)return 0;

  const pipe=redis.pipeline();
  for(const id of ids){
    pipe.hmget(REDIS_KEYS.riderMeta(id),'lat','lng','speed_ema','last_seen_ms','status');
  }
  const results=await pipe.exec();
  if(!results)return 0;

  const rIds:string[]=[];
  const lats:number[]=[];
  const lngs:number[]=[];
  const spds:number[]=[];
  const onlines:boolean[]=[];
  const seenMs:number[]=[];

  for(let i=0;i<ids.length;i++){
    const id=ids[i];
    const entry=results[i];
    if(!id||!entry||entry[0])continue;
    const vals=entry[1] as (string|null)[];
    const lat=vals[0]!==null&&vals[0]!==undefined?Number(vals[0]):NaN;
    const lng=vals[1]!==null&&vals[1]!==undefined?Number(vals[1]):NaN;
    const spd=vals[2]!==null&&vals[2]!==undefined?Number(vals[2]):7.0;
    const seen=vals[3]!==null&&vals[3]!==undefined?Number(vals[3]):NaN;
    if(!Number.isFinite(lat)||!Number.isFinite(lng)||!Number.isFinite(seen))continue;
    rIds.push(id);
    lats.push(lat);
    lngs.push(lng);
    spds.push(Number.isFinite(spd)&&spd>0?spd:7.0);
    onlines.push(vals[4]==='ONLINE');
    seenMs.push(seen);
  }
  if(rIds.length===0)return 0;

  await pool.query(
    `UPDATE riders AS r
     SET last_lat=v.lat,last_lng=v.lng,speed_ema_mps=v.spd,is_online=v.online,
         last_seen_at=to_timestamp(v.seen_ms/1000.0)
     FROM unnest($1::uuid[],$2::float8[],$3::float8[],$4::float8[],$5::bool[],$6::float8[])
       AS v(id,lat,lng,spd,online,seen_ms)
     WHERE r.id=v.id
       AND (r.last_seen_at IS NULL OR to_timestamp(v.seen_ms/1000.0)>=r.last_seen_at)`,
    [rIds,lats,lngs,spds,onlines,seenMs],
  );
  return rIds.length;
}

export function startRiderLoops(){
  let sweeping=false;
  let flushing=false;

  const sweepTimer=setInterval(()=>{
    if(sweeping)return;
    sweeping=true;
    sweepOfflineRiders()
      .catch(err=>logger.error({err},'offline sweeper error'))
      .finally(()=>{sweeping=false;});
  },env.HEARTBEAT_SWEEP_MS);

  const flushTimer=setInterval(()=>{
    if(flushing)return;
    flushing=true;
    flushDirtyLocations()
      .catch(err=>logger.error({err},'location flush error'))
      .finally(()=>{flushing=false;});
  },env.LOCATION_FLUSH_MS);

  return ()=>{
    clearInterval(sweepTimer);
    clearInterval(flushTimer);
  };
}
