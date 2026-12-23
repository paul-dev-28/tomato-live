import crypto from 'node:crypto';
import type {FastifyInstance} from 'fastify';
import {env} from '../src/config/env.js';

export interface EvalActors{
  riders:{id:string;token:string;capacity:number}[];
  restaurants:{id:string;token:string}[];
  customers:{id:string;token:string}[];
}

export async function spawnActors(
  app:FastifyInstance,
  input:{riders:number;restaurants:number;customers:number;near:{lat:number;lng:number};rider_capacity?:number},
):Promise<EvalActors>{
  const res=await app.inject({
    method:'POST',
    url:'/api/eval/actors',
    payload:{...input,rider_capacity:input.rider_capacity??2},
  });
  if(res.statusCode!==200)throw new Error(`spawnActors failed: ${res.statusCode} ${res.body}`);
  return res.json() as EvalActors;
}

export function signWebhook(rawBody:string,ts=Math.floor(Date.now()/1000),secret=env.PAYMENT_WEBHOOK_SECRET){
  const v1=crypto.createHmac('sha256',secret).update(`${ts}.${rawBody}`).digest('hex');
  return `t=${ts},v1=${v1}`;
}

export async function payOrder(app:FastifyInstance,orderId:string,amount:number,eventId=`wh-${crypto.randomUUID()}`){
  const raw=JSON.stringify({id:eventId,type:'payment.succeeded',data:{order_id:orderId,amount}});
  return app.inject({
    method:'POST',
    url:'/api/payments/webhook',
    headers:{'content-type':'application/json','x-signature':signWebhook(raw)},
    payload:raw,
  });
}

export async function createOrder(
  app:FastifyInstance,
  customerToken:string,
  restaurantId:string,
  total:number,
  idemKey=`idem-${crypto.randomUUID()}`,
  delivery?:{lat:number;lng:number},
){
  return app.inject({
    method:'POST',
    url:'/api/orders',
    headers:{authorization:`Bearer ${customerToken}`,'idempotency-key':idemKey},
    payload:{
      restaurant_id:restaurantId,
      total,
      items:[{name:'Biryani',qty:1,unit_price:total}],
      ...(delivery?{delivery}:{}),
    },
  });
}
