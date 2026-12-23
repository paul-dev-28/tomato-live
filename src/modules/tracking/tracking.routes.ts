import type {FastifyInstance,FastifyRequest} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {AppError} from '../../common/errors.js';
import {extractBearer,verifyJwt,type AuthUser} from '../../common/auth.js';
import {computeEtaSec} from '../../common/geo.js';
import type {OrderStatus} from '../orders/state-machine.js';
import {subscribeChannel} from './pubsub.js';

const orderParams=z.object({id:z.string().uuid()});
const trackQuery=z.object({
  token:z.string().min(1).optional(),
  last_event_id:z.string().optional(),
});

const STREAM_ID_RE=/^\d+-\d+$/;

function resolveAuth(req:FastifyRequest,queryToken?:string):AuthUser{
  if(req.headers.authorization)return verifyJwt(extractBearer(req));
  if(queryToken)return verifyJwt(queryToken);
  throw new AppError(401,'UNAUTHORIZED','Missing Bearer token');
}

function writeSse(res:NodeJS.WritableStream,event:string,data:unknown,id?:string){
  if(id)res.write(`id: ${id}\n`);
  res.write(`event: ${event}\ndata: ${typeof data==='string'?data:JSON.stringify(data)}\n\n`);
}

function extractSseMeta(raw:string):{event:string;id?:string}{
  try{
    const parsed=JSON.parse(raw) as {type?:unknown;sse_id?:unknown};
    return{
      event:typeof parsed.type==='string'&&parsed.type?parsed.type:'update',
      ...(typeof parsed.sse_id==='string'&&parsed.sse_id?{id:parsed.sse_id}:{}),
    };
  }catch{
    return{event:'update'};
  }
}

export async function trackingRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.get('/api/orders/:id/track',{
    schema:{
      tags:['tracking'],
      summary:'Live order tracking SSE stream (snapshot + Last-Event-ID replay)',
      security:[{bearerAuth:[]}],
      params:orderParams,
      querystring:trackQuery,
    },
  },async(req,reply)=>{
    const user=resolveAuth(req,req.query.token);
    const orderId=req.params.id;

    const ordRes=await pool.query<{
      id:string;customer_id:string;restaurant_id:string;rider_id:string|null;batch_id:string|null;
      status:OrderStatus;payment_status:string;dispatch_state:string;
      delivery_lat:number;delivery_lng:number;eta_sec:number|null;eta_at:Date|null;
      surge_multiplier:number;created_at:Date;updated_at:Date;
      rest_lat:number;rest_lng:number;avg_prep_sec:number;
      r_lat:number|null;r_lng:number|null;r_speed:number|null;r_online:boolean|null;r_seen:Date|null;
    }>(
      `SELECT o.id,o.customer_id,o.restaurant_id,o.rider_id,o.batch_id,o.status,o.payment_status,
              o.dispatch_state,o.delivery_lat,o.delivery_lng,o.eta_sec,o.eta_at,o.surge_multiplier,
              o.created_at,o.updated_at,
              rs.lat AS rest_lat,rs.lng AS rest_lng,rs.avg_prep_sec,
              rd.last_lat AS r_lat,rd.last_lng AS r_lng,rd.speed_ema_mps AS r_speed,
              rd.is_online AS r_online,rd.last_seen_at AS r_seen
       FROM orders o
       JOIN restaurants rs ON rs.id=o.restaurant_id
       LEFT JOIN riders rd ON rd.id=o.rider_id
       WHERE o.id=$1`,
      [orderId],
    );
    const order=ordRes.rows[0];
    if(!order)throw new AppError(404,'ORDER_NOT_FOUND','Order not found');

    let allowed=user.role==='ADMIN';
    if(user.role==='CUSTOMER'&&order.customer_id===user.userId)allowed=true;
    if(user.role==='RESTAURANT'&&order.restaurant_id===user.restaurantId)allowed=true;
    if(user.role==='RIDER'&&user.riderId){
      if(order.rider_id===user.riderId){
        allowed=true;
      }else{
        const offRes=await pool.query('SELECT 1 FROM dispatch_offers WHERE order_id=$1 AND rider_id=$2 LIMIT 1',[order.id,user.riderId]);
        if(offRes.rowCount&&offRes.rowCount>0)allowed=true;
      }
    }
    if(!allowed)throw new AppError(403,'FORBIDDEN','You do not have access to track this order');

    const channel=REDIS_KEYS.orderTrackChannel(orderId);
    const stream=REDIS_KEYS.orderTrackStream(orderId);
    const rawLastId=req.headers['last-event-id']??req.query.last_event_id;
    const lastId=typeof rawLastId==='string'&&STREAM_ID_RE.test(rawLastId.trim())?rawLastId.trim():null;

    let ready=false;
    const buffered:string[]=[];
    const sentIds=new Set<string>();
    const unsub=await subscribeChannel(channel,(raw)=>{
      if(!ready){
        buffered.push(raw);
        return;
      }
      if(reply.raw.writableEnded)return;
      const meta=extractSseMeta(raw);
      if(meta.id&&sentIds.has(meta.id))return;
      if(meta.id)sentIds.add(meta.id);
      writeSse(reply.raw,meta.event,raw,meta.id);
    });

    let riderLat=order.r_lat;
    let riderLng=order.r_lng;
    let riderSpeed=order.r_speed;
    let riderOnline=order.r_online;
    let riderSeenMs=order.r_seen?order.r_seen.getTime():null;

    try{
      if(order.rider_id){
        const m=await redis.hmget(REDIS_KEYS.riderMeta(order.rider_id),'lat','lng','speed_ema','status','last_seen_ms');
        if(m[0]!==null&&m[0]!==undefined)riderLat=Number(m[0]);
        if(m[1]!==null&&m[1]!==undefined)riderLng=Number(m[1]);
        if(m[2]!==null&&m[2]!==undefined)riderSpeed=Number(m[2]);
        if(m[3]!==null&&m[3]!==undefined)riderOnline=m[3]==='ONLINE';
        if(m[4]!==null&&m[4]!==undefined)riderSeenMs=Number(m[4]);
      }

      const etaSec=computeEtaSec({
        status:order.status,
        restLat:order.rest_lat,
        restLng:order.rest_lng,
        deliveryLat:order.delivery_lat,
        deliveryLng:order.delivery_lng,
        riderLat,
        riderLng,
        riderSpeedMps:riderSpeed,
        avgPrepSec:order.avg_prep_sec,
        surgeMultiplier:order.surge_multiplier,
        createdAtMs:order.created_at.getTime(),
      });
      const etaAt=order.status==='DELIVERED'
        ?(order.eta_at?order.eta_at.toISOString():new Date().toISOString())
        :(etaSec!==null?new Date(Date.now()+etaSec*1000).toISOString():null);

      let latestStreamId:string|undefined;
      const replayed:{id:string;data:string}[]=[];
      if(lastId){
        const rows=await redis.xrange(stream,`(${lastId}`,'+','COUNT',200);
        for(const row of rows){
          const eid=row[0];
          const fields=row[1];
          const dataIdx=fields.indexOf('data');
          const data=dataIdx>=0?fields[dataIdx+1]:undefined;
          if(eid&&typeof data==='string'){
            replayed.push({id:eid,data});
            latestStreamId=eid;
          }
        }
      }else{
        const latest=await redis.xrevrange(stream,'+','-','COUNT',1);
        if(latest[0]?.[0])latestStreamId=latest[0][0];
      }

      reply.hijack();
      reply.raw.writeHead(200,{
        'Content-Type':'text/event-stream; charset=utf-8',
        'Cache-Control':'no-cache, no-transform',
        'Connection':'keep-alive',
        'X-Accel-Buffering':'no',
        'X-Request-Id':req.id,
        'Access-Control-Allow-Origin':'*',
      });

      writeSse(reply.raw,'snapshot',{
        type:'snapshot',
        order_id:order.id,
        status:order.status,
        payment_status:order.payment_status,
        dispatch_state:order.dispatch_state,
        rider_id:order.rider_id,
        batch_id:order.batch_id,
        lat:riderLat,
        lng:riderLng,
        speed_mps:riderSpeed,
        rider_online:riderOnline,
        rider_last_seen_at:riderSeenMs!==null?new Date(riderSeenMs).toISOString():null,
        eta_sec:etaSec,
        eta_at:etaAt,
        surge_multiplier:order.surge_multiplier,
        ts:new Date().toISOString(),
      },lastId?undefined:latestStreamId);

      for(const item of replayed){
        sentIds.add(item.id);
        const meta=extractSseMeta(item.data);
        writeSse(reply.raw,meta.event,item.data,item.id);
      }

      ready=true;
      for(const raw of buffered){
        const meta=extractSseMeta(raw);
        if(meta.id&&sentIds.has(meta.id))continue;
        if(meta.id)sentIds.add(meta.id);
        writeSse(reply.raw,meta.event,raw,meta.id);
      }
      buffered.length=0;

      const keepalive=setInterval(()=>{
        if(reply.raw.writableEnded)return;
        reply.raw.write(': keepalive\n\n');
      },15000);

      const cleanup=()=>{
        clearInterval(keepalive);
        unsub();
      };
      req.raw.on('close',cleanup);
      req.raw.on('error',cleanup);
    }catch(err){
      unsub();
      throw err;
    }
  });
}
