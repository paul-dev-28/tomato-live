import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb,pool} from '../src/db/index.js';
import {closeRedis} from '../src/redis/index.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {evaluateBatchCandidate} from '../src/modules/dispatch/batching.js';
import {computeSurgeForPoint} from '../src/modules/dispatch/surge.js';
import {createOrder,payOrder,spawnActors} from './helpers.js';

describe('Bonus features: 2-order batching, surge scoring & layered rate limiting',()=>{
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

  it('approves aligned 2-order routes and rejects excessive detours',()=>{
    const good=evaluateBatchCandidate(
      22.57,88.36,
      {status:'READY',restLat:22.571,restLng:88.361,dropLat:22.59,dropLng:88.361},
      22.572,88.361,22.595,88.362,
    );
    expect(good.eligible).toBe(true);
    expect(good.detourKm).toBeLessThanOrEqual(2.5);

    const bad=evaluateBatchCandidate(
      22.57,88.36,
      {status:'READY',restLat:22.571,restLng:88.361,dropLat:22.62,dropLng:88.361},
      22.571,88.362,22.52,88.362,
    );
    expect(bad.eligible).toBe(false);
  });

  it('computes elevated surge multiplier when waiting READY orders outnumber free riders',async()=>{
    const pt={lat:26.8467,lng:80.9462};
    const actors=await spawnActors(app,{riders:1,restaurants:1,customers:1,near:pt});
    const rest=actors.restaurants[0]!;
    const cust=actors.customers[0]!;
    for(let i=0;i<3;i++){
      const o=await createOrder(app,cust.token,rest.id,15000);
      const oid=(o.json() as {id:string}).id;
      await payOrder(app,oid,15000);
      await pool.query(`UPDATE orders SET status='READY',ready_at=NOW() WHERE id=$1`,[oid]);
    }
    const surge=await computeSurgeForPoint(pt.lat,pt.lng);
    expect(surge.waitingOrders).toBeGreaterThanOrEqual(3);
    expect(surge.multiplier).toBeGreaterThanOrEqual(1.5);
  });

  it('emits RateLimit headers and returns 429 once per-user support quota is exceeded',async()=>{
    const actors=await spawnActors(app,{riders:0,restaurants:0,customers:1,near:{lat:22.57,lng:88.36}});
    const cust=actors.customers[0]!;
    let hit429=false;
    for(let i=0;i<32;i++){
      const res=await app.inject({
        method:'POST',
        url:'/api/support/ask',
        headers:{authorization:`Bearer ${cust.token}`},
        payload:{question:'where is my order?'},
      });
      if(i===0){
        expect(res.headers['ratelimit-limit']).toBe('30');
      }
      if(res.statusCode===429){
        expect(res.headers['retry-after']).toBeDefined();
        hit429=true;
        break;
      }
    }
    expect(hit429).toBe(true);
  });
});
