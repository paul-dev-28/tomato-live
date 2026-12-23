import crypto from 'node:crypto';
import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb,pool} from '../src/db/index.js';
import {closeRedis} from '../src/redis/index.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {createOrder,payOrder,spawnActors} from './helpers.js';

describe('M7 grounded AI support & ops delay classification',()=>{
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

  it('grounds answers in real tool calls, classifies delays accurately, and never hallucinates missing orders',async()=>{
    const actors=await spawnActors(app,{riders:0,restaurants:1,customers:1,near:{lat:23.5204,lng:87.3119}});
    const cust=actors.customers[0]!;
    const rest=actors.restaurants[0]!;

    const missingId=crypto.randomUUID();
    const miss=await app.inject({
      method:'POST',
      url:'/api/support/ask',
      headers:{authorization:`Bearer ${cust.token}`},
      payload:{order_id:missingId,question:'where is my order?'},
    });
    expect(miss.statusCode).toBe(200);
    expect(miss.json()).toMatchObject({grounded:true,status:null});

    const ord1=await createOrder(app,cust.token,rest.id,22000);
    const id1=(ord1.json() as {id:string}).id;
    const ask1=await app.inject({
      method:'POST',
      url:'/api/support/ask',
      headers:{authorization:`Bearer ${cust.token}`},
      payload:{order_id:id1,question:'why is it late?'},
    });
    expect(ask1.statusCode).toBe(200);
    const body1=ask1.json() as {status:string;delay_reason:string;grounded:boolean;tool_calls:{name:string}[]};
    expect(body1.status).toBe('PLACED');
    expect(body1.delay_reason).toBe('PAYMENT_PENDING');
    expect(body1.grounded).toBe(true);
    expect(body1.tool_calls.map(t=>t.name)).toContain('get_order_status');
    expect(body1.tool_calls.map(t=>t.name)).toContain('classify_delay_reason');

    await payOrder(app,id1,22000);
    await app.inject({
      method:'POST',
      url:`/api/orders/${id1}/status`,
      headers:{authorization:`Bearer ${rest.token}`},
      payload:{status:'READY'},
    });
    await pool.query(
      `INSERT INTO dispatch_offers(order_id,rider_id,attempt_no,status,expires_at)
       SELECT $1,id,1,'EXPIRED',NOW()-INTERVAL '2 minutes' FROM riders LIMIT 1`,
      [id1],
    );
    await pool.query(`UPDATE orders SET ready_at=NOW()-INTERVAL '2 minutes',dispatch_state='EXHAUSTED' WHERE id=$1`,[id1]);

    const ask2=await app.inject({
      method:'POST',
      url:'/api/support/ask',
      headers:{authorization:`Bearer ${cust.token}`},
      payload:{order_id:id1,question:'where is my order and why is it delayed?'},
    });
    expect(ask2.statusCode).toBe(200);
    const body2=ask2.json() as {status:string;delay_reason:string;answer:string};
    expect(body2.status).toBe('READY');
    expect(['NO_RIDER_AVAILABLE','OFFER_TIMEOUT_CASCADE']).toContain(body2.delay_reason);
    expect(body2.answer.toUpperCase()).toContain('READY');
  });
});
