import crypto from 'node:crypto';
import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {env} from '../../config/env.js';
import {pool} from '../../db/index.js';
import {AppError} from '../../common/errors.js';
import {publishOpsEvent,publishOrderEvent} from '../../common/events.js';

const webhookBody=z.object({
  id:z.string().min(1).max(200),
  type:z.string().min(1).max(100),
  data:z.object({
    order_id:z.string().uuid(),
    amount:z.number().int().nonnegative(),
  }),
});

function verifySignatureHeader(header:string|undefined,rawBody:Buffer){
  if(!header)throw new AppError(401,'MISSING_SIGNATURE','Missing X-Signature header');
  const kv:Record<string,string>={};
  for(const part of header.split(',')){
    const idx=part.indexOf('=');
    if(idx===-1)continue;
    const k=part.slice(0,idx).trim();
    const v=part.slice(idx+1).trim();
    if(k&&v)kv[k]=v;
  }
  const tStr=kv['t'];
  const v1=kv['v1'];
  if(!tStr||!v1||!/^\d+$/.test(tStr)||!/^[0-9a-fA-F]{64}$/.test(v1)){
    throw new AppError(401,'INVALID_SIGNATURE','Malformed X-Signature header');
  }
  const t=Number(tStr);
  const now=Math.floor(Date.now()/1000);
  if(Math.abs(now-t)>env.PAYMENT_WEBHOOK_TOLERANCE_SEC){
    throw new AppError(401,'STALE_SIGNATURE','Webhook signature timestamp outside allowed window');
  }
  const expected=crypto
    .createHmac('sha256',env.PAYMENT_WEBHOOK_SECRET)
    .update(`${tStr}.`)
    .update(rawBody)
    .digest();
  const actual=Buffer.from(v1,'hex');
  if(actual.length!==expected.length||!crypto.timingSafeEqual(actual,expected)){
    throw new AppError(401,'INVALID_SIGNATURE','Webhook HMAC signature verification failed');
  }
}

export async function paymentsRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.post('/api/payments/webhook',{
    preValidation:async(req)=>{
      const raw=req.headers['x-signature'];
      const header=typeof raw==='string'?raw:undefined;
      if(!req.rawBody)throw new AppError(400,'EMPTY_BODY','Missing raw request body');
      verifySignatureHeader(header,req.rawBody);
    },
    schema:{
      tags:['payments'],
      summary:'Signed payment provider webhook (HMAC-SHA256)',
      body:webhookBody,
    },
  },async(req)=>{
    const event=req.body;
    let orderAccepted=false;
    let duplicate=false;

    const client=await pool.connect();
    try{
      await client.query('BEGIN');
      const whRes=await client.query<{event_id:string}>(
        `INSERT INTO processed_webhooks(event_id,event_type,order_id)
         VALUES($1,$2,$3)
         ON CONFLICT(event_id) DO NOTHING
         RETURNING event_id`,
        [event.id,event.type,event.data.order_id],
      );
      if(whRes.rowCount===0){
        await client.query('COMMIT');
        duplicate=true;
        return{received:true,duplicate:true,processed:false,order_id:event.data.order_id};
      }

      const ordRes=await client.query<{id:string;status:string;payment_status:string;total:number}>(
        'SELECT id,status,payment_status,total FROM orders WHERE id=$1 FOR UPDATE',
        [event.data.order_id],
      );
      const order=ordRes.rows[0];
      if(!order)throw new AppError(404,'ORDER_NOT_FOUND','Order not found');

      if(event.type==='payment.succeeded'){
        if(event.data.amount!==order.total){
          throw new AppError(400,'AMOUNT_MISMATCH',`Expected ${order.total}, got ${event.data.amount}`);
        }
        if(order.payment_status!=='PAID'){
          if(order.status==='PLACED'){
            await client.query(
              `UPDATE orders SET payment_status='PAID',status='ACCEPTED',updated_at=NOW() WHERE id=$1`,
              [order.id],
            );
            await client.query(
              `INSERT INTO order_events(order_id,event_type,from_status,to_status,actor_role,metadata)
               VALUES($1,'PAYMENT_SUCCEEDED','PLACED','ACCEPTED','SYSTEM',$2::jsonb)`,
              [order.id,JSON.stringify({event_id:event.id,amount:event.data.amount})],
            );
            orderAccepted=true;
          }else{
            await client.query(
              `UPDATE orders SET payment_status='PAID',updated_at=NOW() WHERE id=$1`,
              [order.id],
            );
            await client.query(
              `INSERT INTO order_events(order_id,event_type,actor_role,metadata)
               VALUES($1,'PAYMENT_SUCCEEDED','SYSTEM',$2::jsonb)`,
              [order.id,JSON.stringify({event_id:event.id,amount:event.data.amount})],
            );
          }
        }
      }else if(event.type==='payment.failed'&&order.payment_status==='PENDING'){
        await client.query(
          `UPDATE orders SET payment_status='FAILED',updated_at=NOW() WHERE id=$1`,
          [order.id],
        );
        await client.query(
          `INSERT INTO order_events(order_id,event_type,actor_role,metadata)
           VALUES($1,'PAYMENT_FAILED','SYSTEM',$2::jsonb)`,
          [order.id,JSON.stringify({event_id:event.id,amount:event.data.amount})],
        );
      }

      await client.query('COMMIT');
    }catch(err){
      await client.query('ROLLBACK');
      throw err;
    }finally{
      client.release();
    }

    if(!duplicate&&orderAccepted){
      await publishOrderEvent({
        type:'status',
        order_id:event.data.order_id,
        status:'ACCEPTED',
        payment_status:'PAID',
        ts:new Date().toISOString(),
      });
      await publishOpsEvent({type:'ORDER_ACCEPTED',order_id:event.data.order_id});
    }

    return{received:true,duplicate:false,processed:true,order_id:event.data.order_id};
  });
}
