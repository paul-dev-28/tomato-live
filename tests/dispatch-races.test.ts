import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb,pool} from '../src/db/index.js';
import {closeRedis,redis} from '../src/redis/index.js';
import {REDIS_KEYS} from '../src/redis/keys.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {relayOutbox,startDispatchWorkers} from '../src/modules/dispatch/dispatch.worker.js';
import {sweepOfflineRiders} from '../src/modules/riders/riders.worker.js';
import {createOrder,payOrder,spawnActors} from './helpers.js';

describe('G1/M4 dispatch concurrency races & timeout safety',()=>{
  let app:FastifyInstance;
  let stopWorkers:(()=>Promise<void>)|null=null;

  beforeAll(async()=>{
    app=await buildApp();
    await app.ready();
    stopWorkers=startDispatchWorkers();
  });

  afterAll(async()=>{
    if(stopWorkers)await stopWorkers();
    await app.close();
    await closeQueues();
    await closeRedis();
    await closeDb();
  });

  it('prevents double assignment under 20x parallel accept and rejects late expired accepts',async()=>{
    const actors=await spawnActors(app,{riders:1,restaurants:1,customers:1,near:{lat:12.9716,lng:77.5946}});
    const rider=actors.riders[0]!;
    const rest=actors.restaurants[0]!;
    const cust=actors.customers[0]!;

    const ordRes=await createOrder(app,cust.token,rest.id,32000);
    const orderId=(ordRes.json() as {id:string}).id;
    await payOrder(app,orderId,32000);

    const ready=await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rest.token}`},
      payload:{status:'READY'},
    });
    expect(ready.statusCode).toBe(200);
    await relayOutbox();

    let offerId='';
    for(let i=0;i<25;i++){
      const offRes=await app.inject({
        method:'GET',
        url:`/api/riders/${rider.id}/offers`,
        headers:{authorization:`Bearer ${rider.token}`},
      });
      const offers=(offRes.json() as {offers:{offer_id:string;order_id:string}[]}).offers;
      const match=offers.find(o=>o.order_id===orderId);
      if(match){
        offerId=match.offer_id;
        break;
      }
      await new Promise(r=>setTimeout(r,150));
    }
    expect(offerId).not.toBe('');

    const storm=await Promise.all(
      Array.from({length:20},()=>app.inject({
        method:'POST',
        url:`/api/riders/${rider.id}/offers/${offerId}/accept`,
        headers:{authorization:`Bearer ${rider.token}`},
      })),
    );
    expect(storm.filter(r=>r.statusCode===200)).toHaveLength(1);
    expect(storm.filter(r=>r.statusCode===409)).toHaveLength(19);

    const ordDb=await pool.query<{rider_id:string}>('SELECT rider_id FROM orders WHERE id=$1',[orderId]);
    expect(ordDb.rows[0]?.rider_id).toBe(rider.id);

    await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rider.token}`},
      payload:{status:'PICKED_UP'},
    });
    await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rider.token}`},
      payload:{status:'DELIVERED'},
    });
    const rdAfter=await pool.query<{active_order_count:number}>('SELECT active_order_count FROM riders WHERE id=$1',[rider.id]);
    expect(rdAfter.rows[0]?.active_order_count).toBe(0);

    const ord2Res=await createOrder(app,cust.token,rest.id,21000);
    const order2Id=(ord2Res.json() as {id:string}).id;
    await payOrder(app,order2Id,21000);
    await app.inject({
      method:'POST',
      url:`/api/orders/${order2Id}/status`,
      headers:{authorization:`Bearer ${rest.token}`},
      payload:{status:'READY'},
    });
    const expOff=await pool.query<{id:string}>(
      `INSERT INTO dispatch_offers(order_id,rider_id,attempt_no,status,expires_at)
       VALUES($1,$2,1,'PENDING',NOW()-INTERVAL '1 second')
       RETURNING id`,
      [order2Id,rider.id],
    );
    const late=await app.inject({
      method:'POST',
      url:`/api/riders/${rider.id}/offers/${expOff.rows[0]!.id}/accept`,
      headers:{authorization:`Bearer ${rider.token}`},
    });
    expect(late.statusCode).toBe(409);
    expect((late.json() as {error:{code:string}}).error.code).toBe('OFFER_EXPIRED');
  });

  it('strictly enforces rider capacity=2 under parallel triple accept and skips offline riders',async()=>{
    const actors=await spawnActors(app,{riders:2,restaurants:1,customers:1,near:{lat:13.0827,lng:80.2707},rider_capacity:2});
    const rCap=actors.riders[0]!;
    const rOff=actors.riders[1]!;
    const rest=actors.restaurants[0]!;
    const cust=actors.customers[0]!;

    const staleMs=Date.now()-80_000;
    await redis.zadd(REDIS_KEYS.ridersHeartbeat,staleMs,rOff.id);
    await redis.hset(REDIS_KEYS.riderMeta(rOff.id),'last_seen_ms',String(staleMs));
    await pool.query('UPDATE riders SET last_seen_at=to_timestamp($2/1000.0) WHERE id=$1',[rOff.id,staleMs]);
    await sweepOfflineRiders();

    const orderIds:string[]=[];
    const offerIds:string[]=[];
    for(let i=0;i<3;i++){
      const o=await createOrder(app,cust.token,rest.id,18000+i*100);
      const oid=(o.json() as {id:string}).id;
      await payOrder(app,oid,18000+i*100);
      await app.inject({
        method:'POST',
        url:`/api/orders/${oid}/status`,
        headers:{authorization:`Bearer ${rest.token}`},
        payload:{status:'READY'},
      });
      // Replace any auto-created outbox offer so all 3 offers test rCap's parallel limit atomically.
      await pool.query(`UPDATE dispatch_outbox SET published_at=NOW() WHERE order_id=$1`,[oid]);
      await pool.query(`UPDATE dispatch_offers SET status='CANCELLED' WHERE order_id=$1 AND status='PENDING'`,[oid]);
      const ins=await pool.query<{id:string}>(
        `INSERT INTO dispatch_offers(order_id,rider_id,attempt_no,status,expires_at)
         VALUES($1,$2,1,'PENDING',NOW()+INTERVAL '30 seconds')
         RETURNING id`,
        [oid,rCap.id],
      );
      orderIds.push(oid);
      offerIds.push(ins.rows[0]!.id);
    }

    const tri=await Promise.all(
      offerIds.map(oid=>app.inject({
        method:'POST',
        url:`/api/riders/${rCap.id}/offers/${oid}/accept`,
        headers:{authorization:`Bearer ${rCap.token}`},
      })),
    );
    expect(tri.filter(r=>r.statusCode===200)).toHaveLength(2);
    expect(tri.filter(r=>r.statusCode===409)).toHaveLength(1);

    const rd=await pool.query<{active_order_count:number}>('SELECT active_order_count FROM riders WHERE id=$1',[rCap.id]);
    expect(rd.rows[0]?.active_order_count).toBe(2);

    const batches=await pool.query<{batch_id:string|null}>('SELECT batch_id FROM orders WHERE id=ANY($1::uuid[]) AND rider_id=$2',[orderIds,rCap.id]);
    expect(batches.rows).toHaveLength(2);
    expect(batches.rows.every(r=>r.batch_id!==null)).toBe(true);
  });
});
