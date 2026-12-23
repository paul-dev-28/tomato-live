import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {AppError} from '../../common/errors.js';
import {requireRoles} from '../../common/auth.js';
import {computeEtaSec} from '../../common/geo.js';
import {publishOpsEvent,publishOrderEvent} from '../../common/events.js';
import type {OrderStatus} from '../orders/state-machine.js';

const riderParams=z.object({id:z.string().uuid()});
const offerParams=z.object({id:z.string().uuid(),offerId:z.string().uuid()});

export async function dispatchRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.get('/api/riders/:id/offers',{
    preHandler:[requireRoles('RIDER','ADMIN')],
    schema:{
      tags:['dispatch'],
      summary:'List active pending offers for a rider',
      security:[{bearerAuth:[]}],
      params:riderParams,
    },
  },async(req)=>{
    const user=req.user!;
    const riderId=req.params.id;
    if(user.role==='RIDER'&&user.riderId!==riderId){
      throw new AppError(403,'FORBIDDEN','Cannot view offers for another rider');
    }
    const res=await pool.query<{id:string;order_id:string;attempt_no:number;expires_at:Date}>(
      `SELECT id,order_id,attempt_no,expires_at
       FROM dispatch_offers
       WHERE rider_id=$1 AND status='PENDING' AND expires_at>NOW()
       ORDER BY created_at ASC`,
      [riderId],
    );
    return{
      offers:res.rows.map(row=>({
        offer_id:row.id,
        order_id:row.order_id,
        attempt_no:row.attempt_no,
        expires_at:row.expires_at.toISOString(),
      })),
    };
  });

  r.post('/api/riders/:id/offers/:offerId/accept',{
    preHandler:[requireRoles('RIDER','ADMIN')],
    schema:{
      tags:['dispatch'],
      summary:'Atomically accept a dispatch offer',
      security:[{bearerAuth:[]}],
      params:offerParams,
    },
  },async(req)=>{
    const user=req.user!;
    const {id:riderId,offerId}=req.params;
    if(user.role==='RIDER'&&user.riderId!==riderId){
      throw new AppError(403,'FORBIDDEN','Cannot accept offers for another rider');
    }

    let result:{
      orderId:string;
      offerId:string;
      riderId:string;
      activeCount:number;
      batchId:string|null;
      etaSec:number|null;
      etaAt:Date|null;
      siblingUpdate:{orderId:string;etaSec:number|null;etaAt:Date|null;batchId:string}|null;
    };

    const client=await pool.connect();
    try{
      await client.query('BEGIN');

      const offRes=await client.query<{
        id:string;order_id:string;rider_id:string;status:string;expired:boolean;
      }>(
        `SELECT id,order_id,rider_id,status,(expires_at<=NOW()) AS expired
         FROM dispatch_offers
         WHERE id=$1
         FOR UPDATE`,
        [offerId],
      );
      const offer=offRes.rows[0];
      if(!offer)throw new AppError(404,'OFFER_NOT_FOUND','Offer not found');
      if(offer.rider_id!==riderId)throw new AppError(403,'FORBIDDEN','Offer belongs to another rider');
      if(offer.status==='EXPIRED'||(offer.status==='PENDING'&&offer.expired)){
        throw new AppError(409,'OFFER_EXPIRED','Offer has expired');
      }
      if(offer.status!=='PENDING'){
        throw new AppError(409,'OFFER_NOT_PENDING',`Offer is already ${offer.status}`);
      }

      const ordRes=await client.query<{
        id:string;status:OrderStatus;rider_id:string|null;
        delivery_lat:number;delivery_lng:number;surge_multiplier:number;created_at:Date;
        rest_lat:number;rest_lng:number;avg_prep_sec:number;
      }>(
        `SELECT o.id,o.status,o.rider_id,o.delivery_lat,o.delivery_lng,o.surge_multiplier,o.created_at,
                rs.lat AS rest_lat,rs.lng AS rest_lng,rs.avg_prep_sec
         FROM orders o
         JOIN restaurants rs ON rs.id=o.restaurant_id
         WHERE o.id=$1
         FOR UPDATE OF o`,
        [offer.order_id],
      );
      const order=ordRes.rows[0];
      if(!order)throw new AppError(404,'ORDER_NOT_FOUND','Order not found');
      if(order.status!=='READY'||order.rider_id!==null){
        throw new AppError(409,'ORDER_ALREADY_ASSIGNED','Order is no longer available for assignment');
      }

      const rdRes=await client.query<{
        id:string;is_online:boolean;capacity:number;active_order_count:number;
        last_lat:number|null;last_lng:number|null;speed_ema_mps:number;
      }>(
        `SELECT id,is_online,capacity,active_order_count,last_lat,last_lng,speed_ema_mps
         FROM riders
         WHERE id=$1
         FOR UPDATE`,
        [riderId],
      );
      const rider=rdRes.rows[0];
      if(!rider)throw new AppError(404,'RIDER_NOT_FOUND','Rider not found');
      if(!rider.is_online)throw new AppError(409,'RIDER_OFFLINE','Rider is offline');
      if(rider.active_order_count>=rider.capacity){
        throw new AppError(409,'CAPACITY_EXCEEDED','Rider is at maximum capacity');
      }

      const claimOff=await client.query(
        `UPDATE dispatch_offers
         SET status='ACCEPTED',responded_at=NOW()
         WHERE id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at>NOW()`,
        [offerId,riderId],
      );
      if(claimOff.rowCount!==1)throw new AppError(409,'OFFER_EXPIRED','Offer could not be claimed');

      const updRider=await client.query<{active_order_count:number}>(
        `UPDATE riders
         SET active_order_count=active_order_count+1
         WHERE id=$1 AND is_online=TRUE AND active_order_count<capacity
         RETURNING active_order_count`,
        [riderId],
      );
      if(updRider.rowCount!==1)throw new AppError(409,'CAPACITY_EXCEEDED','Rider capacity check failed');
      const activeCount=updRider.rows[0]!.active_order_count;

      let batchId:string|null=null;
      let siblingUpdate:{orderId:string;etaSec:number|null;etaAt:Date|null;batchId:string}|null=null;

      if(activeCount>1){
        const sibRes=await client.query<{
          id:string;status:OrderStatus;batch_id:string|null;
          delivery_lat:number;delivery_lng:number;surge_multiplier:number;created_at:Date;
          rest_lat:number;rest_lng:number;avg_prep_sec:number;
        }>(
          `SELECT o.id,o.status,o.batch_id,o.delivery_lat,o.delivery_lng,o.surge_multiplier,o.created_at,
                  rs.lat AS rest_lat,rs.lng AS rest_lng,rs.avg_prep_sec
           FROM orders o
           JOIN restaurants rs ON rs.id=o.restaurant_id
           WHERE o.rider_id=$1 AND o.id<>$2 AND o.status IN('READY','PICKED_UP')
           LIMIT 1`,
          [riderId,order.id],
        );
        const sib=sibRes.rows[0];
        if(sib){
          if(sib.batch_id){
            batchId=sib.batch_id;
          }else{
            const bRes=await client.query<{id:string}>(
              'INSERT INTO batches(rider_id) VALUES($1) RETURNING id',
              [riderId],
            );
            batchId=bRes.rows[0]!.id;
          }
          const sibEta=computeEtaSec({
            status:sib.status,
            restLat:sib.rest_lat,
            restLng:sib.rest_lng,
            deliveryLat:sib.delivery_lat,
            deliveryLng:sib.delivery_lng,
            riderLat:rider.last_lat,
            riderLng:rider.last_lng,
            riderSpeedMps:rider.speed_ema_mps,
            avgPrepSec:sib.avg_prep_sec,
            surgeMultiplier:sib.surge_multiplier,
            createdAtMs:sib.created_at.getTime(),
          });
          const sibEtaFinal=sibEta!==null?sibEta+150:null;
          const sibEtaAt=sibEtaFinal!==null?new Date(Date.now()+sibEtaFinal*1000):null;
          await client.query(
            'UPDATE orders SET batch_id=$2,eta_sec=$3,eta_at=$4,updated_at=NOW() WHERE id=$1',
            [sib.id,batchId,sibEtaFinal,sibEtaAt],
          );
          await client.query(
            `INSERT INTO order_events(order_id,event_type,actor_role,metadata)
             VALUES($1,'ORDER_BATCHED','SYSTEM',$2::jsonb)`,
            [sib.id,JSON.stringify({batch_id:batchId,paired_order_id:order.id})],
          );
          siblingUpdate={orderId:sib.id,etaSec:sibEtaFinal,etaAt:sibEtaAt,batchId};
        }
      }

      const baseEta=computeEtaSec({
        status:'READY',
        restLat:order.rest_lat,
        restLng:order.rest_lng,
        deliveryLat:order.delivery_lat,
        deliveryLng:order.delivery_lng,
        riderLat:rider.last_lat,
        riderLng:rider.last_lng,
        riderSpeedMps:rider.speed_ema_mps,
        avgPrepSec:order.avg_prep_sec,
        surgeMultiplier:order.surge_multiplier,
        createdAtMs:order.created_at.getTime(),
      });
      const etaSec=baseEta!==null&&batchId?baseEta+120:baseEta;
      const etaAt=etaSec!==null?new Date(Date.now()+etaSec*1000):null;

      const updOrd=await client.query(
        `UPDATE orders
         SET rider_id=$2,batch_id=$3,dispatch_state='ASSIGNED',eta_sec=$4,eta_at=$5,updated_at=NOW()
         WHERE id=$1 AND status='READY' AND rider_id IS NULL`,
        [order.id,riderId,batchId,etaSec,etaAt],
      );
      if(updOrd.rowCount!==1)throw new AppError(409,'ORDER_ALREADY_ASSIGNED','Order assignment conflict');

      await client.query(
        `INSERT INTO order_events(order_id,event_type,actor_id,actor_role,metadata)
         VALUES($1,'RIDER_ASSIGNED',$2,$3,$4::jsonb)`,
        [order.id,user.userId,user.role,JSON.stringify({offer_id:offerId,rider_id:riderId,batch_id:batchId,active_count:activeCount})],
      );

      await client.query('COMMIT');
      result={orderId:order.id,offerId,riderId,activeCount,batchId,etaSec,etaAt,siblingUpdate};
    }catch(err){
      await client.query('ROLLBACK');
      throw err;
    }finally{
      client.release();
    }

    await redis.hset(REDIS_KEYS.riderMeta(result.riderId),'active_count',String(result.activeCount));

    const ts=new Date().toISOString();
    await publishOrderEvent({
      type:'rider_assigned',
      order_id:result.orderId,
      rider_id:result.riderId,
      offer_id:result.offerId,
      batch_id:result.batchId,
      eta_sec:result.etaSec,
      eta_at:result.etaAt?result.etaAt.toISOString():null,
      ts,
    });
    if(result.siblingUpdate){
      await publishOrderEvent({
        type:'batched',
        order_id:result.siblingUpdate.orderId,
        batch_id:result.siblingUpdate.batchId,
        eta_sec:result.siblingUpdate.etaSec,
        eta_at:result.siblingUpdate.etaAt?result.siblingUpdate.etaAt.toISOString():null,
        ts,
      });
    }
    await publishOpsEvent({
      type:'RIDER_ASSIGNED',
      order_id:result.orderId,
      rider_id:result.riderId,
      batch_id:result.batchId,
      active_count:result.activeCount,
    });

    return{
      accepted:true,
      offer_id:result.offerId,
      order_id:result.orderId,
      rider_id:result.riderId,
      batch_id:result.batchId,
      active_order_count:result.activeCount,
      eta_sec:result.etaSec,
      eta_at:result.etaAt?result.etaAt.toISOString():null,
    };
  });

  r.post('/api/riders/:id/offers/:offerId/reject',{
    preHandler:[requireRoles('RIDER','ADMIN')],
    schema:{
      tags:['dispatch'],
      summary:'Reject an active offer and trigger immediate redispatch',
      security:[{bearerAuth:[]}],
      params:offerParams,
    },
  },async(req)=>{
    const user=req.user!;
    const {id:riderId,offerId}=req.params;
    if(user.role==='RIDER'&&user.riderId!==riderId){
      throw new AppError(403,'FORBIDDEN','Cannot reject offers for another rider');
    }

    let orderId='';
    const client=await pool.connect();
    try{
      await client.query('BEGIN');
      const offRes=await client.query<{id:string;order_id:string;rider_id:string;status:string}>(
        'SELECT id,order_id,rider_id,status FROM dispatch_offers WHERE id=$1 FOR UPDATE',
        [offerId],
      );
      const offer=offRes.rows[0];
      if(!offer)throw new AppError(404,'OFFER_NOT_FOUND','Offer not found');
      if(offer.rider_id!==riderId)throw new AppError(403,'FORBIDDEN','Offer belongs to another rider');
      if(offer.status!=='PENDING')throw new AppError(409,'OFFER_NOT_PENDING',`Offer is already ${offer.status}`);
      orderId=offer.order_id;

      const ordRes=await client.query<{status:string;rider_id:string|null;dispatch_version:number}>(
        'SELECT status,rider_id,dispatch_version FROM orders WHERE id=$1 FOR UPDATE',
        [orderId],
      );
      const order=ordRes.rows[0];

      await client.query(`UPDATE dispatch_offers SET status='REJECTED',responded_at=NOW() WHERE id=$1`,[offerId]);
      await client.query(
        `INSERT INTO rider_offer_exclusions(order_id,rider_id,reason) VALUES($1,$2,'REJECTED') ON CONFLICT DO NOTHING`,
        [orderId,riderId],
      );

      if(order&&order.status==='READY'&&order.rider_id===null){
        const nextVer=order.dispatch_version+1;
        await client.query(
          `UPDATE orders SET dispatch_version=$2,dispatch_state='IDLE',updated_at=NOW() WHERE id=$1`,
          [orderId,nextVer],
        );
        await client.query(
          `INSERT INTO dispatch_outbox(order_id,event_type,dispatch_version,payload)
           VALUES($1,'OFFER_REJECTED_REDISPATCH',$2,$3::jsonb)`,
          [orderId,nextVer,JSON.stringify({order_id:orderId,rider_id:riderId})],
        );
      }

      await client.query('COMMIT');
    }catch(err){
      await client.query('ROLLBACK');
      throw err;
    }finally{
      client.release();
    }

    return{rejected:true,offer_id:offerId,order_id:orderId};
  });
}
