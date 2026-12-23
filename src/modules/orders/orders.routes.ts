import crypto from 'node:crypto';
import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {AppError} from '../../common/errors.js';
import {authenticate,requireRoles} from '../../common/auth.js';
import {publishOpsEvent,publishOrderEvent} from '../../common/events.js';
import {assertTransition,ORDER_STATUSES,type OrderStatus,type PaymentStatus} from './state-machine.js';

interface OrderRow{
  id:string;
  customer_id:string;
  restaurant_id:string;
  rider_id:string|null;
  batch_id:string|null;
  status:OrderStatus;
  payment_status:PaymentStatus;
  total:number;
  items:unknown;
  delivery_lat:number;
  delivery_lng:number;
  dispatch_version:number;
  dispatch_state:string;
  eta_sec:number|null;
  eta_at:Date|null;
  surge_multiplier:number;
  created_at:Date;
  updated_at:Date;
  ready_at:Date|null;
  picked_up_at:Date|null;
  delivered_at:Date|null;
}

const itemSchema=z.object({
  name:z.string().min(1).max(120).optional(),
  sku:z.string().min(1).max(64).optional(),
  item_id:z.string().min(1).max(64).optional(),
  qty:z.number().int().positive().optional(),
  quantity:z.number().int().positive().optional(),
  unit_price:z.number().int().nonnegative().optional(),
  price:z.number().int().nonnegative().optional(),
});

const createOrderBody=z.object({
  restaurant_id:z.string().uuid(),
  items:z.array(itemSchema).default([]),
  total:z.number().int().nonnegative().optional(),
  delivery_lat:z.number().min(-90).max(90).optional(),
  delivery_lng:z.number().min(-180).max(180).optional(),
  delivery:z.object({
    lat:z.number().min(-90).max(90),
    lng:z.number().min(-180).max(180),
  }).optional(),
});

const statusBody=z.object({
  status:z.enum(ORDER_STATUSES),
  reason:z.string().max(300).optional(),
});

const orderParams=z.object({id:z.string().uuid()});

function canonicalJson(val:unknown):string{
  if(val===null||typeof val!=='object')return JSON.stringify(val);
  if(Array.isArray(val))return `[${val.map(canonicalJson).join(',')}]`;
  const obj=val as Record<string,unknown>;
  const keys=Object.keys(obj).sort();
  return `{${keys.map(k=>`${JSON.stringify(k)}:${canonicalJson(obj[k])}`).join(',')}}`;
}

function serializeOrder(row:OrderRow){
  return{
    id:row.id,
    customer_id:row.customer_id,
    restaurant_id:row.restaurant_id,
    rider_id:row.rider_id,
    batch_id:row.batch_id,
    status:row.status,
    payment_status:row.payment_status,
    total:row.total,
    items:row.items,
    delivery_lat:row.delivery_lat,
    delivery_lng:row.delivery_lng,
    dispatch_version:row.dispatch_version,
    dispatch_state:row.dispatch_state,
    eta_sec:row.eta_sec,
    eta_at:row.eta_at?row.eta_at.toISOString():null,
    surge_multiplier:row.surge_multiplier,
    created_at:row.created_at.toISOString(),
    updated_at:row.updated_at.toISOString(),
    ready_at:row.ready_at?row.ready_at.toISOString():null,
    picked_up_at:row.picked_up_at?row.picked_up_at.toISOString():null,
    delivered_at:row.delivered_at?row.delivered_at.toISOString():null,
  };
}

export async function ordersRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.post('/api/orders',{
    preHandler:[requireRoles('CUSTOMER','ADMIN')],
    schema:{
      tags:['orders'],
      summary:'Create order (requires Idempotency-Key header)',
      security:[{bearerAuth:[]}],
      body:createOrderBody,
    },
  },async(req,reply)=>{
    const rawKey=req.headers['idempotency-key'];
    const idemKey=typeof rawKey==='string'?rawKey.trim():'';
    if(!idemKey||idemKey.length>200){
      throw new AppError(400,'IDEMPOTENCY_KEY_REQUIRED','Idempotency-Key header is required');
    }

    const body=req.body;
    const reqHash=crypto.createHash('sha256').update(canonicalJson(body)).digest('hex');

    let computedTotal=0;
    let hasItemPrice=false;
    for(const it of body.items){
      const p=it.unit_price??it.price;
      const q=it.qty??it.quantity??1;
      if(p!==undefined){
        hasItemPrice=true;
        computedTotal+=p*q;
      }
    }
    const finalTotal=body.total!==undefined?body.total:(hasItemPrice?computedTotal:undefined);
    if(finalTotal===undefined)throw new AppError(400,'TOTAL_REQUIRED','Provide total or priced items');
    if(body.total!==undefined&&hasItemPrice&&computedTotal!==body.total){
      throw new AppError(400,'TOTAL_MISMATCH','Provided total does not match sum of items');
    }

    const user=req.user!;
    const client=await pool.connect();
    try{
      await client.query('BEGIN');
      const lockRes=await client.query<{id:string}>(
        `INSERT INTO idempotency_keys(user_id,idempotency_key,request_hash,state)
         VALUES($1,$2,$3,'IN_PROGRESS')
         ON CONFLICT(user_id,idempotency_key) DO NOTHING
         RETURNING id`,
        [user.userId,idemKey,reqHash],
      );

      if(lockRes.rowCount===0){
        const existingRes=await client.query<{
          request_hash:string;state:string;status_code:number|null;response_body:unknown;
        }>(
          'SELECT request_hash,state,status_code,response_body FROM idempotency_keys WHERE user_id=$1 AND idempotency_key=$2',
          [user.userId,idemKey],
        );
        await client.query('COMMIT');
        const ex=existingRes.rows[0];
        if(!ex)throw new AppError(409,'IDEMPOTENCY_CONFLICT','Concurrent request conflict, retry');
        if(ex.request_hash!==reqHash){
          throw new AppError(409,'IDEMPOTENCY_KEY_REUSED','Idempotency-Key reused with different payload');
        }
        if(ex.state!=='COMPLETED'||ex.status_code===null){
          throw new AppError(409,'IDEMPOTENCY_IN_PROGRESS','Request with this Idempotency-Key is still processing');
        }
        reply.header('idempotent-replay','true');
        return reply.code(ex.status_code).send(ex.response_body);
      }

      const restRes=await client.query<{id:string;lat:number;lng:number}>(
        'SELECT id,lat,lng FROM restaurants WHERE id=$1',
        [body.restaurant_id],
      );
      const rest=restRes.rows[0];
      if(!rest)throw new AppError(404,'RESTAURANT_NOT_FOUND','Restaurant not found');

      const deliveryLat=body.delivery_lat??body.delivery?.lat??(rest.lat+0.01);
      const deliveryLng=body.delivery_lng??body.delivery?.lng??(rest.lng+0.01);

      const insRes=await client.query<OrderRow>(
        `INSERT INTO orders(customer_id,restaurant_id,status,payment_status,total,items,delivery_lat,delivery_lng)
         VALUES($1,$2,'PLACED','PENDING',$3,$4::jsonb,$5,$6)
         RETURNING *`,
        [user.userId,rest.id,finalTotal,JSON.stringify(body.items),deliveryLat,deliveryLng],
      );
      const order=insRes.rows[0]!;

      await client.query(
        `INSERT INTO order_events(order_id,event_type,from_status,to_status,actor_id,actor_role,metadata)
         VALUES($1,'ORDER_PLACED',NULL,'PLACED',$2,$3,$4::jsonb)`,
        [order.id,user.userId,user.role,JSON.stringify({total:finalTotal})],
      );

      const responseJson=serializeOrder(order);
      await client.query(
        `UPDATE idempotency_keys
         SET state='COMPLETED',status_code=201,response_body=$2::jsonb
         WHERE id=$1`,
        [lockRes.rows[0]!.id,JSON.stringify(responseJson)],
      );

      await client.query('COMMIT');

      await publishOrderEvent({
        type:'status',
        order_id:order.id,
        status:order.status,
        payment_status:order.payment_status,
        ts:new Date().toISOString(),
      });
      await publishOpsEvent({type:'ORDER_PLACED',order_id:order.id,status:order.status});

      return reply.code(201).send(responseJson);
    }catch(err){
      await client.query('ROLLBACK');
      throw err;
    }finally{
      client.release();
    }
  });

  r.get('/api/orders/:id',{
    preHandler:[authenticate],
    schema:{
      tags:['orders'],
      summary:'Get order details',
      security:[{bearerAuth:[]}],
      params:orderParams,
    },
  },async(req)=>{
    const user=req.user!;
    const res=await pool.query<OrderRow>('SELECT * FROM orders WHERE id=$1',[req.params.id]);
    const order=res.rows[0];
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
    if(!allowed)throw new AppError(403,'FORBIDDEN','You do not have access to this order');
    return serializeOrder(order);
  });

  r.post('/api/orders/:id/status',{
    preHandler:[authenticate],
    schema:{
      tags:['orders'],
      summary:'Transition order status',
      security:[{bearerAuth:[]}],
      params:orderParams,
      body:statusBody,
    },
  },async(req)=>{
    const user=req.user!;
    const {status:target,reason}=req.body;
    const orderId=req.params.id;
    let updatedRiderCount:{riderId:string;activeCount:number}|null=null;
    let updatedOrder:OrderRow;

    const client=await pool.connect();
    try{
      await client.query('BEGIN');

      if(target==='CANCELLED'){
        await client.query(
          `SELECT id FROM dispatch_offers WHERE order_id=$1 AND status='PENDING' FOR UPDATE`,
          [orderId],
        );
      }

      const ordRes=await client.query<OrderRow>('SELECT * FROM orders WHERE id=$1 FOR UPDATE',[orderId]);
      const order=ordRes.rows[0];
      if(!order)throw new AppError(404,'ORDER_NOT_FOUND','Order not found');

      if(user.role==='CUSTOMER'&&order.customer_id!==user.userId){
        throw new AppError(403,'FORBIDDEN','Not your order');
      }
      if(user.role==='RESTAURANT'&&order.restaurant_id!==user.restaurantId){
        throw new AppError(403,'FORBIDDEN','Order belongs to another restaurant');
      }
      if(user.role==='RIDER'&&order.rider_id!==user.riderId){
        throw new AppError(403,'FORBIDDEN','Order is not assigned to this rider');
      }

      assertTransition(order.status,target,order.payment_status,user.role);

      if(target==='PICKED_UP'&&!order.rider_id){
        throw new AppError(409,'NO_RIDER_ASSIGNED','Cannot pick up order without an assigned rider');
      }

      if(target==='READY'){
        const nextVer=order.dispatch_version+1;
        const uRes=await client.query<OrderRow>(
          `UPDATE orders
           SET status='READY',ready_at=NOW(),updated_at=NOW(),dispatch_version=$2,dispatch_state='IDLE'
           WHERE id=$1
           RETURNING *`,
          [order.id,nextVer],
        );
        updatedOrder=uRes.rows[0]!;
        await client.query(
          `INSERT INTO dispatch_outbox(order_id,event_type,dispatch_version,payload)
           VALUES($1,'ORDER_READY',$2,$3::jsonb)`,
          [order.id,nextVer,JSON.stringify({order_id:order.id,restaurant_id:order.restaurant_id,dispatch_version:nextVer})],
        );
      }else if(target==='PICKED_UP'){
        const uRes=await client.query<OrderRow>(
          `UPDATE orders SET status='PICKED_UP',picked_up_at=NOW(),updated_at=NOW() WHERE id=$1 RETURNING *`,
          [order.id],
        );
        updatedOrder=uRes.rows[0]!;
      }else if(target==='DELIVERED'){
        const uRes=await client.query<OrderRow>(
          `UPDATE orders SET status='DELIVERED',delivered_at=NOW(),eta_sec=0,eta_at=NOW(),updated_at=NOW() WHERE id=$1 RETURNING *`,
          [order.id],
        );
        updatedOrder=uRes.rows[0]!;
        if(order.rider_id){
          const rdRes=await client.query<{active_order_count:number}>(
            `UPDATE riders SET active_order_count=GREATEST(active_order_count-1,0) WHERE id=$1 RETURNING active_order_count`,
            [order.rider_id],
          );
          if(rdRes.rows[0])updatedRiderCount={riderId:order.rider_id,activeCount:rdRes.rows[0].active_order_count};
        }
      }else if(target==='CANCELLED'){
        await client.query(
          `UPDATE dispatch_offers SET status='CANCELLED',responded_at=NOW() WHERE order_id=$1 AND status='PENDING'`,
          [order.id],
        );
        const uRes=await client.query<OrderRow>(
          `UPDATE orders SET status='CANCELLED',dispatch_state='IDLE',eta_sec=NULL,eta_at=NULL,updated_at=NOW() WHERE id=$1 RETURNING *`,
          [order.id],
        );
        updatedOrder=uRes.rows[0]!;
        if(order.rider_id){
          const rdRes=await client.query<{active_order_count:number}>(
            `UPDATE riders SET active_order_count=GREATEST(active_order_count-1,0) WHERE id=$1 RETURNING active_order_count`,
            [order.rider_id],
          );
          if(rdRes.rows[0])updatedRiderCount={riderId:order.rider_id,activeCount:rdRes.rows[0].active_order_count};
        }
      }else{
        const uRes=await client.query<OrderRow>(
          `UPDATE orders SET status=$2,updated_at=NOW() WHERE id=$1 RETURNING *`,
          [order.id,target],
        );
        updatedOrder=uRes.rows[0]!;
      }

      await client.query(
        `INSERT INTO order_events(order_id,event_type,from_status,to_status,actor_id,actor_role,metadata)
         VALUES($1,'STATUS_CHANGED',$2,$3,$4,$5,$6::jsonb)`,
        [order.id,order.status,target,user.userId,user.role,JSON.stringify(reason?{reason}:{})],
      );

      await client.query('COMMIT');
    }catch(err){
      await client.query('ROLLBACK');
      throw err;
    }finally{
      client.release();
    }

    if(updatedRiderCount){
      await redis.hset(REDIS_KEYS.riderMeta(updatedRiderCount.riderId),'active_count',String(updatedRiderCount.activeCount));
    }

    await publishOrderEvent({
      type:'status',
      order_id:updatedOrder.id,
      status:updatedOrder.status,
      payment_status:updatedOrder.payment_status,
      rider_id:updatedOrder.rider_id,
      eta_sec:updatedOrder.eta_sec,
      ts:new Date().toISOString(),
    });
    await publishOpsEvent({type:'ORDER_STATUS',order_id:updatedOrder.id,status:updatedOrder.status});

    return serializeOrder(updatedOrder);
  });
}
