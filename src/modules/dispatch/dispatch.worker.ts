import {Worker,type Job} from 'bullmq';
import {env} from '../../config/env.js';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {logger} from '../../common/logger.js';
import {publishOpsEvent,publishOrderEvent} from '../../common/events.js';
import {
  DISPATCH_QUEUE,
  TIMEOUT_QUEUE,
  dispatchQueue,
  timeoutQueue,
  getBullConnection,
  type DispatchJobData,
  type TimeoutJobData,
} from './queues.js';
import {computeSurgeForPoint} from './surge.js';
import {evaluateBatchCandidate} from './batching.js';

const NORMAL_RADII=[2,4,7,12];
const SURGE_RADII=[3,6,10,15];
const RETRY_DELAYS_MS=[5000,10000,15000,20000,30000];
const MAX_RETRIES=20;

interface CandidateRow{
  id:string;
  capacity:number;
  active_order_count:number;
  last_lat:number|null;
  last_lng:number|null;
}

interface ActiveOrderRow{
  rider_id:string;
  status:'READY'|'PICKED_UP';
  delivery_lat:number;
  delivery_lng:number;
  rest_lat:number;
  rest_lng:number;
}

export async function relayOutbox(){
  const client=await pool.connect();
  const publishedIds:string[]=[];
  try{
    await client.query('BEGIN');
    const res=await client.query<{id:string;order_id:string;dispatch_version:number;attempt_no:string}>(
      `SELECT o.id,o.order_id,o.dispatch_version,
              (SELECT COUNT(*)+1 FROM dispatch_offers d WHERE d.order_id=o.order_id) AS attempt_no
       FROM dispatch_outbox o
       WHERE o.published_at IS NULL
       ORDER BY o.id ASC
       FOR UPDATE OF o SKIP LOCKED
       LIMIT 50`,
    );
    if(res.rows.length===0){
      await client.query('COMMIT');
      return 0;
    }
    for(const row of res.rows){
      try{
        await dispatchQueue.add(
          'assign',
          {orderId:row.order_id,dispatchVersion:row.dispatch_version,attemptNo:Number(row.attempt_no),retryCount:0},
          {jobId:`dispatch-${row.order_id}-${row.dispatch_version}`},
        );
        publishedIds.push(row.id);
      }catch(err){
        logger.error({err,outboxId:row.id,orderId:row.order_id},'outbox enqueue failed, will retry');
      }
    }
    if(publishedIds.length>0){
      await client.query(
        'UPDATE dispatch_outbox SET published_at=NOW() WHERE id=ANY($1::bigint[])',
        [publishedIds],
      );
    }
    await client.query('COMMIT');
    return publishedIds.length;
  }catch(err){
    await client.query('ROLLBACK');
    throw err;
  }finally{
    client.release();
  }
}

async function processDispatch(job:Job<DispatchJobData>){
  const {orderId,dispatchVersion,attemptNo,retryCount}=job.data;

  const ordRes=await pool.query<{
    id:string;status:string;rider_id:string|null;dispatch_version:number;
    delivery_lat:number;delivery_lng:number;rest_lat:number;rest_lng:number;
  }>(
    `SELECT o.id,o.status,o.rider_id,o.dispatch_version,o.delivery_lat,o.delivery_lng,
            rs.lat AS rest_lat,rs.lng AS rest_lng
     FROM orders o
     JOIN restaurants rs ON rs.id=o.restaurant_id
     WHERE o.id=$1`,
    [orderId],
  );
  const order=ordRes.rows[0];
  if(!order||order.status!=='READY'||order.rider_id!==null||order.dispatch_version!==dispatchVersion){
    return {skipped:true};
  }

  const liveRes=await pool.query(
    `SELECT id FROM dispatch_offers WHERE order_id=$1 AND status='PENDING' LIMIT 1`,
    [orderId],
  );
  if(liveRes.rowCount&&liveRes.rowCount>0)return {skipped:true,reason:'pending_offer_exists'};

  const exclRes=await pool.query<{rider_id:string}>(
    'SELECT rider_id FROM rider_offer_exclusions WHERE order_id=$1',
    [orderId],
  );
  const excluded=new Set(exclRes.rows.map(r=>r.rider_id));

  const surge=await computeSurgeForPoint(order.rest_lat,order.rest_lng);
  const underSurge=surge.multiplier>=1.25;
  const radii=surge.multiplier>=1.5?SURGE_RADII:NORMAL_RADII;
  const nowMs=Date.now();
  const cutoffMs=nowMs-env.RIDER_OFFLINE_SEC*1000;

  let candidates:{riderId:string;score:number;batched:boolean;distKm:number}[]=[];

  for(const radiusKm of radii){
    const raw=await redis.geosearch(
      REDIS_KEYS.ridersGeo,
      'FROMLONLAT',order.rest_lng,order.rest_lat,
      'BYRADIUS',radiusKm,'km',
      'ASC','COUNT',50,'WITHDIST',
    ) as [string,string][];

    if(!Array.isArray(raw)||raw.length===0)continue;

    const distMap=new Map<string,number>();
    const ids:string[]=[];
    for(const pair of raw){
      const rid=pair[0];
      const d=Number(pair[1]);
      if(!rid||excluded.has(rid)||!Number.isFinite(d))continue;
      distMap.set(rid,d);
      ids.push(rid);
    }
    if(ids.length===0)continue;

    const pipe=redis.pipeline();
    for(const rid of ids)pipe.hmget(REDIS_KEYS.riderMeta(rid),'last_seen_ms','status','lat','lng');
    const metaResults=await pipe.exec();

    const freshIds:string[]=[];
    const metaPos=new Map<string,{lat:number;lng:number}>();
    for(let i=0;i<ids.length;i++){
      const rid=ids[i]!;
      const entry=metaResults?.[i];
      if(!entry||entry[0])continue;
      const vals=entry[1] as (string|null)[];
      const seen=vals[0]!==null&&vals[0]!==undefined?Number(vals[0]):0;
      const status=vals[1];
      if(status==='ONLINE'&&seen>cutoffMs){
        freshIds.push(rid);
        const lat=vals[2]!==null&&vals[2]!==undefined?Number(vals[2]):NaN;
        const lng=vals[3]!==null&&vals[3]!==undefined?Number(vals[3]):NaN;
        if(Number.isFinite(lat)&&Number.isFinite(lng))metaPos.set(rid,{lat,lng});
      }
    }
    if(freshIds.length===0)continue;

    const candRes=await pool.query<CandidateRow>(
      `SELECT r.id,r.capacity,r.active_order_count,r.last_lat,r.last_lng
       FROM riders r
       WHERE r.id=ANY($1::uuid[])
         AND r.is_online=TRUE
         AND r.active_order_count<r.capacity
         AND NOT EXISTS(
           SELECT 1 FROM dispatch_offers o2
           WHERE o2.rider_id=r.id AND o2.status='PENDING' AND o2.expires_at>NOW()
         )`,
      [freshIds],
    );
    if(candRes.rows.length===0)continue;

    const busyIds=candRes.rows.filter(r=>r.active_order_count>0).map(r=>r.id);
    const activeByRider=new Map<string,ActiveOrderRow>();
    if(busyIds.length>0){
      const actRes=await pool.query<ActiveOrderRow>(
        `SELECT o.rider_id,o.status,o.delivery_lat,o.delivery_lng,rs.lat AS rest_lat,rs.lng AS rest_lng
         FROM orders o
         JOIN restaurants rs ON rs.id=o.restaurant_id
         WHERE o.rider_id=ANY($1::uuid[]) AND o.status IN('READY','PICKED_UP')`,
        [busyIds],
      );
      for(const row of actRes.rows){
        if(!activeByRider.has(row.rider_id))activeByRider.set(row.rider_id,row);
      }
    }

    for(const cand of candRes.rows){
      const distKm=distMap.get(cand.id)??radiusKm;
      const pos=metaPos.get(cand.id);
      const rLat=pos?.lat??cand.last_lat??order.rest_lat;
      const rLng=pos?.lng??cand.last_lng??order.rest_lng;
      let score=distKm;
      let batched=false;

      if(cand.active_order_count>0){
        const existing=activeByRider.get(cand.id);
        if(existing){
          const chk=evaluateBatchCandidate(
            rLat,rLng,
            {status:existing.status,restLat:existing.rest_lat,restLng:existing.rest_lng,dropLat:existing.delivery_lat,dropLng:existing.delivery_lng},
            order.rest_lat,order.rest_lng,order.delivery_lat,order.delivery_lng,
            underSurge,
          );
          if(!chk.eligible)continue;
          score=distKm+chk.scoreAdjustKm;
          batched=true;
        }
      }

      candidates.push({riderId:cand.id,score,batched,distKm});
    }

    if(candidates.length>0){
      candidates.sort((a,b)=>a.score-b.score);
      break;
    }
  }

  if(candidates.length===0){
    const nextRetry=retryCount+1;
    await pool.query(
      `UPDATE orders SET dispatch_state=$2,surge_multiplier=$3,updated_at=NOW() WHERE id=$1 AND status='READY' AND rider_id IS NULL`,
      [orderId,nextRetry>=MAX_RETRIES?'EXHAUSTED':'IDLE',surge.multiplier],
    );
    if(retryCount===0){
      await pool.query(
        `INSERT INTO order_events(order_id,event_type,actor_role,metadata)
         VALUES($1,'NO_RIDER_AVAILABLE','SYSTEM',$2::jsonb)`,
        [orderId,JSON.stringify({attempt_no:attemptNo,surge_multiplier:surge.multiplier})],
      );
      await publishOrderEvent({
        type:'dispatch_waiting',
        order_id:orderId,
        reason:'NO_RIDER_AVAILABLE',
        surge_multiplier:surge.multiplier,
        ts:new Date().toISOString(),
      });
    }
    if(nextRetry<MAX_RETRIES){
      const delayMs=RETRY_DELAYS_MS[Math.min(retryCount,RETRY_DELAYS_MS.length-1)]!;
      await dispatchQueue.add(
        'assign',
        {orderId,dispatchVersion,attemptNo,retryCount:nextRetry},
        {delay:delayMs,jobId:`dispatch-retry-${orderId}-${dispatchVersion}-${nextRetry}`},
      );
    }
    return {offered:false,reason:'NO_RIDER_AVAILABLE',retry:nextRetry};
  }

  let chosen:typeof candidates[number]|null=null;
  let offerId:string|null=null;
  let expiresAt:Date|null=null;

  for(const pick of candidates.slice(0,5)){
    const client=await pool.connect();
    try{
      await client.query('BEGIN');
      const lockRes=await client.query<{status:string;rider_id:string|null;dispatch_version:number}>(
        'SELECT status,rider_id,dispatch_version FROM orders WHERE id=$1 FOR UPDATE',
        [orderId],
      );
      const locked=lockRes.rows[0];
      if(!locked||locked.status!=='READY'||locked.rider_id!==null||locked.dispatch_version!==dispatchVersion){
        await client.query('ROLLBACK');
        return {skipped:true};
      }
      const rdLock=await client.query<{is_online:boolean;active_order_count:number;capacity:number}>(
        `SELECT is_online,active_order_count,capacity FROM riders WHERE id=$1 FOR UPDATE`,
        [pick.riderId],
      );
      const pendingCheck=await client.query(
        `SELECT 1 FROM dispatch_offers WHERE rider_id=$1 AND status='PENDING' AND expires_at>NOW() LIMIT 1`,
        [pick.riderId],
      );
      const rState=rdLock.rows[0];
      const hasPending=(pendingCheck.rowCount??0)>0;
      if(!rState||!rState.is_online||rState.active_order_count>=rState.capacity||hasPending){
        await client.query('ROLLBACK');
        continue;
      }
      const offRes=await client.query<{id:string;expires_at:Date}>(
        `INSERT INTO dispatch_offers(order_id,rider_id,attempt_no,status,expires_at)
         VALUES($1,$2,$3,'PENDING',NOW()+make_interval(secs=>$4))
         RETURNING id,expires_at`,
        [orderId,pick.riderId,attemptNo,env.OFFER_TIMEOUT_SEC],
      );
      offerId=offRes.rows[0]!.id;
      expiresAt=offRes.rows[0]!.expires_at;
      chosen=pick;
      await client.query(
        `UPDATE orders SET dispatch_state='OFFERING',surge_multiplier=$2,updated_at=NOW() WHERE id=$1`,
        [orderId,surge.multiplier],
      );
      await client.query(
        `INSERT INTO order_events(order_id,event_type,actor_role,metadata)
         VALUES($1,'OFFER_CREATED','SYSTEM',$2::jsonb)`,
        [
          orderId,
          JSON.stringify({
            offer_id:offerId,
            rider_id:pick.riderId,
            attempt_no:attemptNo,
            distance_km:Number(pick.distKm.toFixed(2)),
            batched_candidate:pick.batched,
            surge_multiplier:surge.multiplier,
          }),
        ],
      );
      await client.query('COMMIT');
      break;
    }catch(err){
      await client.query('ROLLBACK');
      const code=(err as {code?:string})?.code;
      if(code==='23505')return {skipped:true,reason:'offer_conflict'};
      throw err;
    }finally{
      client.release();
    }
  }

  if(!chosen||!offerId||!expiresAt){
    if(retryCount<MAX_RETRIES){
      await dispatchQueue.add(
        'assign',
        {orderId,dispatchVersion,attemptNo,retryCount:retryCount+1},
        {delay:50+Math.floor(Math.random()*100),jobId:`dispatch-race-${orderId}-${dispatchVersion}-${retryCount+1}-${Date.now()}`},
      );
    }
    return {skipped:true,reason:'rider_taken_in_race'};
  }

  await timeoutQueue.add(
    'expire',
    {offerId,orderId,riderId:chosen.riderId,dispatchVersion},
    {delay:env.OFFER_TIMEOUT_SEC*1000,jobId:`timeout-${offerId}`},
  );

  await publishOrderEvent({
    type:'offer_created',
    order_id:orderId,
    offer_id:offerId,
    rider_id:chosen.riderId,
    attempt_no:attemptNo,
    expires_at:expiresAt.toISOString(),
    surge_multiplier:surge.multiplier,
    batched_candidate:chosen.batched,
    ts:new Date().toISOString(),
  });
  await publishOpsEvent({
    type:'OFFER_CREATED',
    order_id:orderId,
    offer_id:offerId,
    rider_id:chosen.riderId,
    attempt_no:attemptNo,
    surge_multiplier:surge.multiplier,
  });

  return {offered:true,offerId,riderId:chosen.riderId,batched:chosen.batched};
}

async function processTimeout(job:Job<TimeoutJobData>){
  const {offerId,orderId,riderId}=job.data;
  let expired=false;
  let nextVer:number|null=null;

  const client=await pool.connect();
  try{
    await client.query('BEGIN');
    const offRes=await client.query<{id:string;status:string;expires_at:Date}>(
      'SELECT id,status,expires_at FROM dispatch_offers WHERE id=$1 FOR UPDATE',
      [offerId],
    );
    const offer=offRes.rows[0];
    if(!offer||offer.status!=='PENDING'){
      await client.query('COMMIT');
      return {skipped:true};
    }

    const remainingMs=offer.expires_at.getTime()-Date.now();
    if(remainingMs>150){
      await client.query('COMMIT');
      await timeoutQueue.add('expire',job.data,{delay:remainingMs,jobId:`timeout-resched-${offerId}-${Date.now()}`});
      return {rescheduled:true,remainingMs};
    }

    const ordRes=await client.query<{status:string;rider_id:string|null;dispatch_version:number}>(
      'SELECT status,rider_id,dispatch_version FROM orders WHERE id=$1 FOR UPDATE',
      [orderId],
    );
    const order=ordRes.rows[0];

    await client.query(
      `UPDATE dispatch_offers SET status='EXPIRED',responded_at=NOW() WHERE id=$1`,
      [offerId],
    );
    await client.query(
      `INSERT INTO rider_offer_exclusions(order_id,rider_id,reason)
       VALUES($1,$2,'TIMEOUT')
       ON CONFLICT(order_id,rider_id) DO NOTHING`,
      [orderId,riderId],
    );

    if(order&&order.status==='READY'&&order.rider_id===null){
      nextVer=order.dispatch_version+1;
      await client.query(
        `UPDATE orders SET dispatch_version=$2,dispatch_state='IDLE',updated_at=NOW() WHERE id=$1`,
        [orderId,nextVer],
      );
      await client.query(
        `INSERT INTO order_events(order_id,event_type,actor_role,metadata)
         VALUES($1,'OFFER_EXPIRED','SYSTEM',$2::jsonb)`,
        [orderId,JSON.stringify({offer_id:offerId,rider_id:riderId})],
      );
      await client.query(
        `INSERT INTO dispatch_outbox(order_id,event_type,dispatch_version,payload)
         VALUES($1,'OFFER_TIMEOUT_REDISPATCH',$2,$3::jsonb)`,
        [orderId,nextVer,JSON.stringify({order_id:orderId,prev_offer_id:offerId,rider_id:riderId})],
      );
      expired=true;
    }

    await client.query('COMMIT');
  }catch(err){
    await client.query('ROLLBACK');
    throw err;
  }finally{
    client.release();
  }

  if(expired){
    await publishOrderEvent({
      type:'offer_expired',
      order_id:orderId,
      offer_id:offerId,
      rider_id:riderId,
      ts:new Date().toISOString(),
    });
    await publishOpsEvent({
      type:'OFFER_EXPIRED',
      order_id:orderId,
      offer_id:offerId,
      rider_id:riderId,
      next_version:nextVer,
    });
  }

  return {expired,nextVer};
}

export function startDispatchWorkers(){
  const connection=getBullConnection();
  let polling=false;

  const outboxTimer=setInterval(()=>{
    if(polling)return;
    polling=true;
    relayOutbox()
      .catch(err=>logger.error({err},'outbox relay error'))
      .finally(()=>{polling=false;});
  },env.OUTBOX_POLL_MS);

  const assignWorker=new Worker<DispatchJobData>(DISPATCH_QUEUE,processDispatch,{
    connection,
    concurrency:10,
  });

  const timeoutWorker=new Worker<TimeoutJobData>(TIMEOUT_QUEUE,processTimeout,{
    connection,
    concurrency:10,
  });

  assignWorker.on('failed',(job,err)=>logger.error({jobId:job?.id,err},'dispatch job failed'));
  timeoutWorker.on('failed',(job,err)=>logger.error({jobId:job?.id,err},'timeout job failed'));

  return async()=>{
    clearInterval(outboxTimer);
    await Promise.allSettled([assignWorker.close(),timeoutWorker.close()]);
  };
}
