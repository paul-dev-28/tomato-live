import crypto from 'node:crypto';
import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb,pool} from '../src/db/index.js';
import {closeRedis} from '../src/redis/index.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {createOrder,payOrder,spawnActors} from './helpers.js';

describe('M2 state machine & dual idempotency',()=>{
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

  it('requires Idempotency-Key and prevents duplicates on parallel bursts',async()=>{
    const actors=await spawnActors(app,{riders:0,restaurants:1,customers:1,near:{lat:22.58,lng:88.37}});
    const cust=actors.customers[0]!;
    const rest=actors.restaurants[0]!;

    const noKey=await app.inject({
      method:'POST',
      url:'/api/orders',
      headers:{authorization:`Bearer ${cust.token}`},
      payload:{restaurant_id:rest.id,total:25000,items:[]},
    });
    expect(noKey.statusCode).toBe(400);

    const key=`burst-${crypto.randomUUID()}`;
    const results=await Promise.all(
      Array.from({length:10},()=>createOrder(app,cust.token,rest.id,25000,key)),
    );
    const created=results.filter(r=>r.statusCode===201);
    const inProg=results.filter(r=>r.statusCode===409);
    expect(created.length).toBeGreaterThanOrEqual(1);
    expect(created.length+inProg.length).toBe(10);
    const ids=new Set(created.map(r=>(r.json() as {id:string}).id));
    expect(ids.size).toBe(1);

    const cntRes=await pool.query<{cnt:string}>('SELECT COUNT(*) AS cnt FROM orders WHERE customer_id=$1',[cust.id]);
    expect(Number(cntRes.rows[0]?.cnt)).toBe(1);

    const replay=await createOrder(app,cust.token,rest.id,25000,key);
    expect(replay.statusCode).toBe(201);
    expect(replay.headers['idempotent-replay']).toBe('true');

    const reused=await createOrder(app,cust.token,rest.id,99900,key);
    expect(reused.statusCode).toBe(409);
    expect((reused.json() as {error:{code:string}}).error.code).toBe('IDEMPOTENCY_KEY_REUSED');
  });

  it('rejects illegal transitions and accepting before payment',async()=>{
    const actors=await spawnActors(app,{riders:1,restaurants:1,customers:1,near:{lat:22.58,lng:88.37}});
    const cust=actors.customers[0]!;
    const rest=actors.restaurants[0]!;

    const ord=await createOrder(app,cust.token,rest.id,30000);
    const orderId=(ord.json() as {id:string}).id;

    const skipPay=await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rest.token}`},
      payload:{status:'ACCEPTED'},
    });
    expect(skipPay.statusCode).toBe(409);
    expect((skipPay.json() as {error:{code:string}}).error.code).toBe('PAYMENT_REQUIRED');

    const jump=await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rest.token}`},
      payload:{status:'DELIVERED'},
    });
    expect(jump.statusCode).toBe(409);

    const paid=await payOrder(app,orderId,30000);
    expect(paid.statusCode).toBe(200);

    const fetched=await app.inject({
      method:'GET',
      url:`/api/orders/${orderId}`,
      headers:{authorization:`Bearer ${cust.token}`},
    });
    expect(fetched.json()).toMatchObject({id:orderId,status:'ACCEPTED',payment_status:'PAID',total:30000});

    const cancel=await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${cust.token}`},
      payload:{status:'CANCELLED'},
    });
    expect(cancel.statusCode).toBe(200);
    expect((cancel.json() as {status:string}).status).toBe('CANCELLED');

    const afterCancel=await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rest.token}`},
      payload:{status:'READY'},
    });
    expect(afterCancel.statusCode).toBe(409);
  });
});
