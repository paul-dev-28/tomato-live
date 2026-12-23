import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb,pool} from '../src/db/index.js';
import {closeRedis,redis} from '../src/redis/index.js';
import {REDIS_KEYS} from '../src/redis/keys.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {createOrder,payOrder,spawnActors} from './helpers.js';

describe('M5 live SSE tracking & ETA updates',()=>{
  let app:FastifyInstance;
  let baseUrl='';

  beforeAll(async()=>{
    app=await buildApp();
    await app.listen({port:0,host:'127.0.0.1'});
    const addr=app.server.address();
    if(!addr||typeof addr==='string')throw new Error('unexpected server address');
    baseUrl=`http://127.0.0.1:${addr.port}`;
  });

  afterAll(async()=>{
    await app.close();
    await closeQueues();
    await closeRedis();
    await closeDb();
  });

  it('streams snapshot and live location updates with decreasing ETA as rider moves closer',async()=>{
    const restPt={lat:28.6139,lng:77.209};
    const dropPt={lat:28.6439,lng:77.209};
    const actors=await spawnActors(app,{riders:1,restaurants:1,customers:1,near:restPt});
    const rider=actors.riders[0]!;
    const rest=actors.restaurants[0]!;
    const cust=actors.customers[0]!;

    const ord=await createOrder(app,cust.token,rest.id,40000,undefined,dropPt);
    const orderId=(ord.json() as {id:string}).id;
    await payOrder(app,orderId,40000);
    await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rest.token}`},
      payload:{status:'READY'},
    });
    await pool.query('UPDATE orders SET rider_id=$2,dispatch_state=$3 WHERE id=$1',[orderId,rider.id,'ASSIGNED']);
    await pool.query('UPDATE riders SET active_order_count=1 WHERE id=$1',[rider.id]);
    await redis.hset(REDIS_KEYS.riderMeta(rider.id),'active_count','1');
    await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${rider.token}`},
      payload:{status:'PICKED_UP'},
    });

    const controller=new AbortController();
    const res=await fetch(`${baseUrl}/api/orders/${orderId}/track`,{
      headers:{authorization:`Bearer ${cust.token}`},
      signal:controller.signal,
    });
    expect(res.status).toBe(200);
    expect(res.headers.get('content-type')).toContain('text/event-stream');

    const reader=res.body!.getReader();
    const decoder=new TextDecoder();
    let buf='';
    const readChunkUntil=async(needle:string)=>{
      const deadline=Date.now()+4000;
      while(!buf.includes(needle)&&Date.now()<deadline){
        const {value,done}=await reader.read();
        if(done)break;
        buf+=decoder.decode(value,{stream:true});
      }
      return buf;
    };

    try{
      await readChunkUntil('event: snapshot');
      expect(buf).toContain('event: snapshot');

      await app.inject({
        method:'POST',
        url:`/api/riders/${rider.id}/location`,
        headers:{authorization:`Bearer ${rider.token}`},
        payload:{lat:28.62,lng:77.209,speed_mps:8},
      });
      await readChunkUntil('28.62');

      await app.inject({
        method:'POST',
        url:`/api/riders/${rider.id}/location`,
        headers:{authorization:`Bearer ${rider.token}`},
        payload:{lat:28.64,lng:77.209,speed_mps:8},
      });
      await readChunkUntil('28.64');

      const etas=[...buf.matchAll(/"eta_sec":(\d+)/g)].map(m=>Number(m[1]));
      expect(etas.length).toBeGreaterThanOrEqual(2);
      expect(etas[etas.length-1]!).toBeLessThan(etas[0]!);
    }finally{
      controller.abort();
      await reader.cancel().catch(()=>{});
    }
  });
});
