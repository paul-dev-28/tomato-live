import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {AppError} from '../../common/errors.js';
import {requireRoles} from '../../common/auth.js';
import {computeEtaSec,haversineKm} from '../../common/geo.js';
import {publishOpsEvent,publishOrderEvent} from '../../common/events.js';
import type {OrderStatus} from '../orders/state-machine.js';

const riderParams=z.object({id:z.string().uuid()});

const locationBody=z.object({
  lat:z.number().min(-90).max(90),
  lng:z.number().min(-180).max(180),
  heading:z.number().min(0).max(360).optional(),
  speed_mps:z.number().min(0).max(40).optional(),
  ts:z.union([z.number().finite().positive(),z.string().min(1)]).optional(),
});

function parseClientTsMs(ts?:number|string):number|null{
  if(ts===undefined)return null;
  if(typeof ts==='number')return ts<1e12?Math.round(ts*1000):Math.round(ts);
  const parsed=Date.parse(ts);
  return Number.isNaN(parsed)?null:parsed;
}

export async function ridersRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.post('/api/riders/:id/location',{
    preHandler:[requireRoles('RIDER','ADMIN')],
    schema:{
      tags:['riders'],
      summary:'Ingest rider GPS ping (Redis GEO + heartbeat)',
      security:[{bearerAuth:[]}],
      params:riderParams,
      body:locationBody,
    },
  },async(req)=>{
    const user=req.user!;
    const riderId=req.params.id;
    if(user.role==='RIDER'&&user.riderId!==riderId){
      throw new AppError(403,'FORBIDDEN','Cannot update another rider location');
    }

    const {lat,lng,heading,speed_mps:clientSpeed}=req.body;
    const nowMs=Date.now();
    const clientTsMs=parseClientTsMs(req.body.ts);
    const metaKey=REDIS_KEYS.riderMeta(riderId);

    const prev=await redis.hmget(metaKey,'lat','lng','speed_ema','last_seen_ms','capacity','active_count','status','ping_ts_ms');
    let prevLat=prev[0]!==null&&prev[0]!==undefined?Number(prev[0]):null;
    let prevLng=prev[1]!==null&&prev[1]!==undefined?Number(prev[1]):null;
    let prevSpeed=prev[2]!==null&&prev[2]!==undefined?Number(prev[2]):7.0;
    let prevSeenMs=prev[3]!==null&&prev[3]!==undefined?Number(prev[3]):null;
    let capacity=prev[4]!==null&&prev[4]!==undefined?Number(prev[4]):null;
    let activeCount=prev[5]!==null&&prev[5]!==undefined?Number(prev[5]):null;
    let prevStatus=prev[6]??null;
    const prevPingTsMs=prev[7]!==null&&prev[7]!==undefined?Number(prev[7]):null;

    if(capacity===null||activeCount===null){
      const res=await pool.query<{
        capacity:number;active_order_count:number;is_online:boolean;
        last_lat:number|null;last_lng:number|null;speed_ema_mps:number;last_seen_at:Date|null;
      }>(
        'SELECT capacity,active_order_count,is_online,last_lat,last_lng,speed_ema_mps,last_seen_at FROM riders WHERE id=$1',
        [riderId],
      );
      const row=res.rows[0];
      if(!row)throw new AppError(404,'RIDER_NOT_FOUND','Rider not found');
      capacity=row.capacity;
      activeCount=row.active_order_count;
      prevStatus=row.is_online?'ONLINE':'OFFLINE';
      if(prevLat===null)prevLat=row.last_lat;
      if(prevLng===null)prevLng=row.last_lng;
      if(prevSeenMs===null&&row.last_seen_at)prevSeenMs=row.last_seen_at.getTime();
      prevSpeed=row.speed_ema_mps;
    }

    if(clientTsMs!==null&&prevPingTsMs!==null&&clientTsMs<prevPingTsMs){
      return{
        ok:true,
        stale:true,
        rider_id:riderId,
        lat:prevLat??lat,
        lng:prevLng??lng,
        status:prevStatus??'ONLINE',
        speed_mps:prevSpeed,
        last_seen_at:new Date(prevSeenMs??nowMs).toISOString(),
        active_orders_updated:0,
      };
    }

    let nextSpeed=Number.isFinite(prevSpeed)&&prevSpeed>0?prevSpeed:7.0;
    if(clientSpeed!==undefined&&clientSpeed>0&&clientSpeed<=22){
      nextSpeed=0.4*clientSpeed+0.6*nextSpeed;
    }else if(prevLat!==null&&prevLng!==null&&prevSeenMs!==null){
      const dtSec=(nowMs-prevSeenMs)/1000;
      if(dtSec>=0.5&&dtSec<=120){
        const instSpeed=(haversineKm(prevLat,prevLng,lat,lng)*1000)/dtSec;
        if(instSpeed>=0.5&&instSpeed<=22){
          nextSpeed=0.3*instSpeed+0.7*nextSpeed;
        }
      }
    }
    nextSpeed=Number(nextSpeed.toFixed(2));

    const fields:Record<string,string>={
      lat:String(lat),
      lng:String(lng),
      speed_ema:String(nextSpeed),
      last_seen_ms:String(nowMs),
      capacity:String(capacity),
      active_count:String(activeCount),
      status:'ONLINE',
      ...(heading!==undefined?{heading:String(heading)}:{}),
      ...(clientTsMs!==null?{ping_ts_ms:String(clientTsMs)}:{}),
    };

    const pipe=redis.pipeline();
    pipe.geoadd(REDIS_KEYS.ridersGeo,lng,lat,riderId);
    pipe.zadd(REDIS_KEYS.ridersHeartbeat,nowMs,riderId);
    pipe.hset(metaKey,fields);
    pipe.sadd(REDIS_KEYS.ridersDirty,riderId);
    await pipe.exec();

    if(prevStatus!=='ONLINE'){
      await pool.query(
        'UPDATE riders SET is_online=TRUE,last_lat=$2,last_lng=$3,speed_ema_mps=$4,last_seen_at=to_timestamp($5/1000.0) WHERE id=$1',
        [riderId,lat,lng,nextSpeed,nowMs],
      );
    }

    let updatedOrders=0;
    if(activeCount>0){
      const ordRes=await pool.query<{
        id:string;status:OrderStatus;delivery_lat:number;delivery_lng:number;
        surge_multiplier:number;rest_lat:number;rest_lng:number;avg_prep_sec:number;created_at:Date;
      }>(
        `SELECT o.id,o.status,o.delivery_lat,o.delivery_lng,o.surge_multiplier,o.created_at,
                rs.lat AS rest_lat,rs.lng AS rest_lng,rs.avg_prep_sec
         FROM orders o
         JOIN restaurants rs ON rs.id=o.restaurant_id
         WHERE o.rider_id=$1 AND o.status IN('READY','PICKED_UP')`,
        [riderId],
      );

      for(const ord of ordRes.rows){
        const etaSec=computeEtaSec({
          status:ord.status,
          restLat:ord.rest_lat,
          restLng:ord.rest_lng,
          deliveryLat:ord.delivery_lat,
          deliveryLng:ord.delivery_lng,
          riderLat:lat,
          riderLng:lng,
          riderSpeedMps:nextSpeed,
          avgPrepSec:ord.avg_prep_sec,
          surgeMultiplier:ord.surge_multiplier,
          createdAtMs:ord.created_at.getTime(),
        });
        const etaAt=etaSec!==null?new Date(nowMs+etaSec*1000):null;
        await pool.query(
          'UPDATE orders SET eta_sec=$2,eta_at=$3,updated_at=NOW() WHERE id=$1',
          [ord.id,etaSec,etaAt],
        );
        await publishOrderEvent({
          type:'location',
          order_id:ord.id,
          rider_id:riderId,
          status:ord.status,
          lat,
          lng,
          speed_mps:nextSpeed,
          ...(heading!==undefined?{heading}:{}),
          eta_sec:etaSec,
          eta_at:etaAt?etaAt.toISOString():null,
          ts:new Date(nowMs).toISOString(),
        });
        updatedOrders++;
      }
    }

    await publishOpsEvent({
      type:'RIDER_LOC',
      rider_id:riderId,
      lat,
      lng,
      active_count:activeCount,
      status:'ONLINE',
    });

    return{
      ok:true,
      stale:false,
      rider_id:riderId,
      lat,
      lng,
      status:'ONLINE',
      speed_mps:nextSpeed,
      last_seen_at:new Date(nowMs).toISOString(),
      active_orders_updated:updatedOrders,
    };
  });

  r.get('/api/riders/:id',{
    preHandler:[requireRoles('RIDER','ADMIN')],
    schema:{
      tags:['riders'],
      summary:'Get rider status and live location',
      security:[{bearerAuth:[]}],
      params:riderParams,
    },
  },async(req)=>{
    const user=req.user!;
    const riderId=req.params.id;
    if(user.role==='RIDER'&&user.riderId!==riderId){
      throw new AppError(403,'FORBIDDEN','Cannot access another rider profile');
    }
    const res=await pool.query<{
      id:string;capacity:number;active_order_count:number;is_online:boolean;
      last_lat:number|null;last_lng:number|null;speed_ema_mps:number;last_seen_at:Date|null;
    }>(
      'SELECT id,capacity,active_order_count,is_online,last_lat,last_lng,speed_ema_mps,last_seen_at FROM riders WHERE id=$1',
      [riderId],
    );
    const row=res.rows[0];
    if(!row)throw new AppError(404,'RIDER_NOT_FOUND','Rider not found');
    const meta=await redis.hmget(REDIS_KEYS.riderMeta(riderId),'lat','lng','last_seen_ms','status','speed_ema');
    const seenMs=meta[2]!==null&&meta[2]!==undefined?Number(meta[2]):(row.last_seen_at?row.last_seen_at.getTime():null);
    return{
      id:row.id,
      capacity:row.capacity,
      active_order_count:row.active_order_count,
      is_online:meta[3]!==null&&meta[3]!==undefined?meta[3]==='ONLINE':row.is_online,
      lat:meta[0]!==null&&meta[0]!==undefined?Number(meta[0]):row.last_lat,
      lng:meta[1]!==null&&meta[1]!==undefined?Number(meta[1]):row.last_lng,
      speed_mps:meta[4]!==null&&meta[4]!==undefined?Number(meta[4]):row.speed_ema_mps,
      last_seen_at:seenMs!==null?new Date(seenMs).toISOString():null,
    };
  });
}
