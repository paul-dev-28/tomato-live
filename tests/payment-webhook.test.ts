import crypto from 'node:crypto';
import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb} from '../src/db/index.js';
import {closeRedis} from '../src/redis/index.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {createOrder,signWebhook,spawnActors} from './helpers.js';

describe('M6 hardened payment webhook',()=>{
  let app:FastifyInstance;

  beforeAll(async()=>{
    app=await buildApp();
    await app.ready();
  });

  afterAll(async()=>{
    await app.close();
    await closeQueues();
    await closeRedis();
    await closeDb();
  });

  it('rejects missing, forged, altered-byte, stale-timestamp, and mismatched-amount webhooks and dedupes replays',async()=>{
    const actors=await spawnActors(app,{riders:0,restaurants:1,customers:1,near:{lat:22.59,lng:88.38}});
    const cust=actors.customers[0]!;
    const rest=actors.restaurants[0]!;
    const ord=await createOrder(app,cust.token,rest.id,50000);
    const orderId=(ord.json() as {id:string}).id;

    const eventId=`ev-${crypto.randomUUID()}`;
    const raw=JSON.stringify({id:eventId,type:'payment.succeeded',data:{order_id:orderId,amount:50000}});

    const noSig=await app.inject({
      method:'POST',
      url:'/api/payments/webhook',
      headers:{'content-type':'application/json'},
      payload:raw,
    });
    expect(noSig.statusCode).toBe(401);

    const forged=await app.inject({
      method:'POST',
      url:'/api/payments/webhook',
      headers:{'content-type':'application/json','x-signature':signWebhook(raw,undefined,'wrong_secret')},
      payload:raw,
    });
    expect(forged.statusCode).toBe(401);

    const altered=await app.inject({
      method:'POST',
      url:'/api/payments/webhook',
      headers:{'content-type':'application/json','x-signature':signWebhook(raw)},
      payload:` ${raw}`,
    });
    expect(altered.statusCode).toBe(401);

    const staleTs=Math.floor(Date.now()/1000)-600;
    const stale=await app.inject({
      method:'POST',
      url:'/api/payments/webhook',
      headers:{'content-type':'application/json','x-signature':signWebhook(raw,staleTs)},
      payload:raw,
    });
    expect(stale.statusCode).toBe(401);

    const wrongAmtRaw=JSON.stringify({id:`ev-${crypto.randomUUID()}`,type:'payment.succeeded',data:{order_id:orderId,amount:100}});
    const wrongAmt=await app.inject({
      method:'POST',
      url:'/api/payments/webhook',
      headers:{'content-type':'application/json','x-signature':signWebhook(wrongAmtRaw)},
      payload:wrongAmtRaw,
    });
    expect(wrongAmt.statusCode).toBe(400);

    const ok=await app.inject({
      method:'POST',
      url:'/api/payments/webhook',
      headers:{'content-type':'application/json','x-signature':signWebhook(raw)},
      payload:raw,
    });
    expect(ok.statusCode).toBe(200);
    expect(ok.json()).toMatchObject({received:true,duplicate:false,processed:true});

    const dup=await app.inject({
      method:'POST',
      url:'/api/payments/webhook',
      headers:{'content-type':'application/json','x-signature':signWebhook(raw)},
      payload:raw,
    });
    expect(dup.statusCode).toBe(200);
    expect(dup.json()).toMatchObject({received:true,duplicate:true,processed:false});
  });
});
