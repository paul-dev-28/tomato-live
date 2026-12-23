import {env} from '../../config/env.js';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {computeEtaSec,roadDistanceKm} from '../../common/geo.js';
import type {OrderStatus} from '../orders/state-machine.js';

export type DelayReason=
  |'ON_TRACK'
  |'PAYMENT_PENDING'
  |'RESTAURANT_PREP_DELAY'
  |'NO_RIDER_AVAILABLE'
  |'OFFER_TIMEOUT_CASCADE'
  |'RIDER_OFFLINE_OR_STALE'
  |'BATCH_DETOUR_DELAY'
  |'RIDER_STATIONARY'
  |'ORDER_CANCELLED'
  |'DELIVERED';

export type OpsSeverity='INFO'|'WARN'|'HIGH';

export interface ToolTrace{
  name:string;
  args:Record<string,unknown>;
  result:Record<string,unknown>;
}

interface OrderJoined{
  id:string;
  customer_id:string;
  restaurant_id:string;
  rider_id:string|null;
  batch_id:string|null;
  status:OrderStatus;
  payment_status:string;
  dispatch_state:string;
  total:number;
  delivery_lat:number;
  delivery_lng:number;
  eta_sec:number|null;
  eta_at:Date|null;
  surge_multiplier:number;
  created_at:Date;
  updated_at:Date;
  ready_at:Date|null;
  picked_up_at:Date|null;
  delivered_at:Date|null;
  rest_name:string;
  rest_lat:number;
  rest_lng:number;
  avg_prep_sec:number;
  r_lat:number|null;
  r_lng:number|null;
  r_speed:number|null;
  r_online:boolean|null;
  r_seen:Date|null;
}

async function fetchOrderJoined(orderId:string):Promise<OrderJoined|null>{
  const res=await pool.query<OrderJoined>(
    `SELECT o.id,o.customer_id,o.restaurant_id,o.rider_id,o.batch_id,o.status,o.payment_status,
            o.dispatch_state,o.total,o.delivery_lat,o.delivery_lng,o.eta_sec,o.eta_at,
            o.surge_multiplier,o.created_at,o.updated_at,o.ready_at,o.picked_up_at,o.delivered_at,
            rs.name AS rest_name,rs.lat AS rest_lat,rs.lng AS rest_lng,rs.avg_prep_sec,
            rd.last_lat AS r_lat,rd.last_lng AS r_lng,rd.speed_ema_mps AS r_speed,
            rd.is_online AS r_online,rd.last_seen_at AS r_seen
     FROM orders o
     JOIN restaurants rs ON rs.id=o.restaurant_id
     LEFT JOIN riders rd ON rd.id=o.rider_id
     WHERE o.id=$1`,
    [orderId],
  );
  return res.rows[0]??null;
}

export async function toolGetOrderStatus(orderId:string):Promise<Record<string,unknown>>{
  const o=await fetchOrderJoined(orderId);
  if(!o)return{found:false,order_id:orderId};
  const nowMs=Date.now();
  const stageRef=o.picked_up_at??o.ready_at??o.updated_at??o.created_at;
  let rLat=o.r_lat;
  let rLng=o.r_lng;
  let rSpeed=o.r_speed;
  if(o.rider_id){
    const m=await redis.hmget(REDIS_KEYS.riderMeta(o.rider_id),'lat','lng','speed_ema');
    if(m[0]!==null&&m[0]!==undefined)rLat=Number(m[0]);
    if(m[1]!==null&&m[1]!==undefined)rLng=Number(m[1]);
    if(m[2]!==null&&m[2]!==undefined)rSpeed=Number(m[2]);
  }
  const etaSec=computeEtaSec({
    status:o.status,
    restLat:o.rest_lat,
    restLng:o.rest_lng,
    deliveryLat:o.delivery_lat,
    deliveryLng:o.delivery_lng,
    riderLat:rLat,
    riderLng:rLng,
    riderSpeedMps:rSpeed,
    avgPrepSec:o.avg_prep_sec,
    surgeMultiplier:o.surge_multiplier,
    createdAtMs:o.created_at.getTime(),
  });
  return{
    found:true,
    order_id:o.id,
    restaurant_name:o.rest_name,
    status:o.status,
    payment_status:o.payment_status,
    dispatch_state:o.dispatch_state,
    total:o.total,
    rider_assigned:Boolean(o.rider_id),
    rider_id:o.rider_id,
    batched:Boolean(o.batch_id),
    batch_id:o.batch_id,
    surge_multiplier:o.surge_multiplier,
    eta_sec:etaSec,
    eta_at:etaSec!==null?new Date(nowMs+etaSec*1000).toISOString():null,
    stage_age_sec:Math.max(0,Math.round((nowMs-stageRef.getTime())/1000)),
    created_at:o.created_at.toISOString(),
    ready_at:o.ready_at?o.ready_at.toISOString():null,
    picked_up_at:o.picked_up_at?o.picked_up_at.toISOString():null,
    delivered_at:o.delivered_at?o.delivered_at.toISOString():null,
  };
}

export async function toolGetOrderTimeline(orderId:string):Promise<Record<string,unknown>>{
  const evRes=await pool.query<{
    event_type:string;from_status:string|null;to_status:string|null;actor_role:string|null;created_at:Date;
  }>(
    `SELECT event_type,from_status,to_status,actor_role,created_at
     FROM order_events
     WHERE order_id=$1
     ORDER BY id ASC
     LIMIT 50`,
    [orderId],
  );
  const offRes=await pool.query<{status:string;cnt:string}>(
    'SELECT status,COUNT(*) AS cnt FROM dispatch_offers WHERE order_id=$1 GROUP BY status',
    [orderId],
  );
  const offers:Record<string,number>={PENDING:0,ACCEPTED:0,EXPIRED:0,REJECTED:0,CANCELLED:0};
  let totalOffers=0;
  for(const row of offRes.rows){
    const n=Number(row.cnt);
    offers[row.status]=n;
    totalOffers+=n;
  }
  return{
    order_id:orderId,
    events:evRes.rows.map(r=>({
      event_type:r.event_type,
      from_status:r.from_status,
      to_status:r.to_status,
      actor_role:r.actor_role,
      at:r.created_at.toISOString(),
    })),
    offer_summary:{
      total_offers:totalOffers,
      pending_offers:offers['PENDING']??0,
      accepted_offers:offers['ACCEPTED']??0,
      expired_offers:offers['EXPIRED']??0,
      rejected_offers:offers['REJECTED']??0,
    },
  };
}

export async function toolGetRiderProgress(orderId:string):Promise<Record<string,unknown>>{
  const o=await fetchOrderJoined(orderId);
  if(!o)return{found:false,order_id:orderId};
  if(!o.rider_id)return{found:true,assigned:false,order_id:orderId};

  const m=await redis.hmget(REDIS_KEYS.riderMeta(o.rider_id),'lat','lng','speed_ema','status','last_seen_ms');
  const lat=m[0]!==null&&m[0]!==undefined?Number(m[0]):o.r_lat;
  const lng=m[1]!==null&&m[1]!==undefined?Number(m[1]):o.r_lng;
  const speed=m[2]!==null&&m[2]!==undefined?Number(m[2]):(o.r_speed??7);
  const online=m[3]!==null&&m[3]!==undefined?m[3]==='ONLINE':Boolean(o.r_online);
  const seenMs=m[4]!==null&&m[4]!==undefined?Number(m[4]):(o.r_seen?o.r_seen.getTime():null);
  const pingAgeSec=seenMs!==null?Math.max(0,Math.round((Date.now()-seenMs)/1000)):null;
  const isStale=pingAgeSec===null||pingAgeSec>env.RIDER_OFFLINE_SEC;

  const targetLat=o.status==='PICKED_UP'?o.delivery_lat:o.rest_lat;
  const targetLng=o.status==='PICKED_UP'?o.delivery_lng:o.rest_lng;
  const distKm=lat!==null&&lng!==null?Number(roadDistanceKm(lat,lng,targetLat,targetLng).toFixed(2)):null;

  return{
    found:true,
    assigned:true,
    order_id:orderId,
    rider_id:o.rider_id,
    is_online:online,
    last_ping_age_sec:pingAgeSec,
    is_stale:isStale,
    speed_mps:Number(speed.toFixed(2)),
    distance_to_next_stop_km:distKm,
    next_stop:o.status==='PICKED_UP'?'customer':'restaurant',
    lat,
    lng,
  };
}

export async function toolClassifyDelayReason(orderId:string):Promise<{
  found:boolean;
  order_id:string;
  delay_reason:DelayReason;
  ops_severity:OpsSeverity;
  evidence:string[];
}>{
  const o=await fetchOrderJoined(orderId);
  if(!o){
    return{found:false,order_id:orderId,delay_reason:'ON_TRACK',ops_severity:'INFO',evidence:['Order not found']};
  }
  const nowMs=Date.now();
  const evidence:string[]=[];

  if(o.status==='CANCELLED'){
    return{found:true,order_id:orderId,delay_reason:'ORDER_CANCELLED',ops_severity:'INFO',evidence:['Order status is CANCELLED']};
  }
  if(o.status==='DELIVERED'){
    return{found:true,order_id:orderId,delay_reason:'DELIVERED',ops_severity:'INFO',evidence:['Order status is DELIVERED']};
  }
  if(o.status==='PLACED'&&o.payment_status!=='PAID'){
    const ageSec=Math.max(0,Math.round((nowMs-o.created_at.getTime())/1000));
    evidence.push(`payment_status is ${o.payment_status}`,`waiting ${ageSec}s in PLACED`);
    return{found:true,order_id:orderId,delay_reason:'PAYMENT_PENDING',ops_severity:ageSec>180?'HIGH':'WARN',evidence};
  }
  if(o.status==='ACCEPTED'){
    const ageSec=Math.max(0,Math.round((nowMs-o.updated_at.getTime())/1000));
    if(ageSec>o.avg_prep_sec){
      evidence.push(`elapsed ${ageSec}s exceeds avg prep SLA ${o.avg_prep_sec}s`);
      return{found:true,order_id:orderId,delay_reason:'RESTAURANT_PREP_DELAY',ops_severity:ageSec>o.avg_prep_sec+300?'HIGH':'WARN',evidence};
    }
    return{found:true,order_id:orderId,delay_reason:'ON_TRACK',ops_severity:'INFO',evidence:[`preparing within SLA (${ageSec}s / ${o.avg_prep_sec}s)`]};
  }

  const timeline=await toolGetOrderTimeline(orderId);
  const offers=timeline['offer_summary'] as {expired_offers:number;total_offers:number};
  const events=timeline['events'] as {event_type:string}[];

  if(o.status==='READY'&&!o.rider_id){
    const readyAgeSec=o.ready_at?Math.max(0,Math.round((nowMs-o.ready_at.getTime())/1000)):0;
    if(offers.expired_offers>=2){
      evidence.push(`${offers.expired_offers} dispatch offers timed out`,`waiting ${readyAgeSec}s for rider`);
      return{found:true,order_id:orderId,delay_reason:'OFFER_TIMEOUT_CASCADE',ops_severity:'HIGH',evidence};
    }
    const noRiderLogged=events.some(e=>e.event_type==='NO_RIDER_AVAILABLE');
    if(o.dispatch_state==='EXHAUSTED'||noRiderLogged||readyAgeSec>45){
      evidence.push(`dispatch_state is ${o.dispatch_state}`,`no rider assigned after ${readyAgeSec}s`);
      if(o.surge_multiplier>1)evidence.push(`surge multiplier is ${o.surge_multiplier}x`);
      return{found:true,order_id:orderId,delay_reason:'NO_RIDER_AVAILABLE',ops_severity:'HIGH',evidence};
    }
    return{found:true,order_id:orderId,delay_reason:'ON_TRACK',ops_severity:'INFO',evidence:[`dispatching rider (${offers.total_offers} offer(s) sent)`]};
  }

  const progress=await toolGetRiderProgress(orderId);
  const isOnline=Boolean(progress['is_online']);
  const isStale=Boolean(progress['is_stale']);
  const pingAge=progress['last_ping_age_sec'];
  const speed=Number(progress['speed_mps']??7);
  const stageRef=o.picked_up_at??o.ready_at??o.updated_at;
  const stageAgeSec=Math.max(0,Math.round((nowMs-stageRef.getTime())/1000));

  if(!isOnline||isStale){
    evidence.push(`rider online=${isOnline}`,`last ping age=${pingAge??'unknown'}s (threshold ${env.RIDER_OFFLINE_SEC}s)`);
    return{found:true,order_id:orderId,delay_reason:'RIDER_OFFLINE_OR_STALE',ops_severity:'HIGH',evidence};
  }
  if(o.batch_id){
    evidence.push(`order is paired in batch ${o.batch_id}`);
    return{found:true,order_id:orderId,delay_reason:'BATCH_DETOUR_DELAY',ops_severity:'WARN',evidence};
  }
  if(speed<=1.0&&stageAgeSec>180){
    evidence.push(`rider speed ${speed} m/s`,`in ${o.status} for ${stageAgeSec}s`);
    return{found:true,order_id:orderId,delay_reason:'RIDER_STATIONARY',ops_severity:'WARN',evidence};
  }

  evidence.push(`rider active (${progress['distance_to_next_stop_km']??'?'} km to ${progress['next_stop']})`);
  return{found:true,order_id:orderId,delay_reason:'ON_TRACK',ops_severity:'INFO',evidence};
}

export async function runSupportTool(name:string,orderId:string):Promise<Record<string,unknown>>{
  if(name==='get_order_status')return toolGetOrderStatus(orderId);
  if(name==='get_order_timeline')return toolGetOrderTimeline(orderId);
  if(name==='get_rider_progress')return toolGetRiderProgress(orderId);
  if(name==='classify_delay_reason')return toolClassifyDelayReason(orderId);
  return{error:`Unknown tool ${name}`};
}
