import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb} from '../src/db/index.js';
import {closeRedis} from '../src/redis/index.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {createOrder,spawnActors} from './helpers.js';

describe('M1 auth, RBAC, validation & docs',()=>{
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

  it('serves health, ready, and OpenAPI docs',async()=>{
    const h=await app.inject({method:'GET',url:'/health'});
    expect(h.statusCode).toBe(200);
    const rd=await app.inject({method:'GET',url:'/ready'});
    expect(rd.statusCode).toBe(200);
    expect(rd.json()).toEqual({status:'ready',postgres:'ok',redis:'ok'});
    const docs=await app.inject({method:'GET',url:'/docs/'});
    expect([200,301,302]).toContain(docs.statusCode);
  });

  it('registers, logs in, and rejects wrong credentials with unified error envelope',async()=>{
    const email=`cust-${Date.now()}@tomato.test`;
    const reg=await app.inject({
      method:'POST',
      url:'/api/auth/register',
      payload:{email,password:'secret123',name:'Test Cust',role:'CUSTOMER'},
    });
    expect(reg.statusCode).toBe(201);
    const token=(reg.json() as {token:string}).token;

    const me=await app.inject({method:'GET',url:'/api/auth/me',headers:{authorization:`Bearer ${token}`}});
    expect(me.statusCode).toBe(200);
    expect((me.json() as {role:string}).role).toBe('CUSTOMER');

    const bad=await app.inject({method:'POST',url:'/api/auth/login',payload:{email,password:'wrongpass'}});
    expect(bad.statusCode).toBe(401);
    expect(bad.json()).toMatchObject({error:{code:'INVALID_CREDENTIALS',request_id:expect.any(String)}});
  });

  it('rejects missing/tampered tokens and enforces cross-role & resource ownership',async()=>{
    const actors=await spawnActors(app,{riders:2,restaurants:1,customers:2,near:{lat:22.5726,lng:88.3639}});
    const c1=actors.customers[0]!;
    const c2=actors.customers[1]!;
    const r1=actors.riders[0]!;
    const r2=actors.riders[1]!;
    const rest=actors.restaurants[0]!;

    const missing=await app.inject({method:'GET',url:'/api/auth/me'});
    expect(missing.statusCode).toBe(401);
    const tampered=await app.inject({
      method:'GET',
      url:'/api/auth/me',
      headers:{authorization:`Bearer ${c1.token.slice(0,-4)}aaaa`},
    });
    expect(tampered.statusCode).toBe(401);

    const ordRes=await createOrder(app,c1.token,rest.id,45000);
    expect(ordRes.statusCode).toBe(201);
    const orderId=(ordRes.json() as {id:string}).id;

    const otherCust=await app.inject({
      method:'GET',
      url:`/api/orders/${orderId}`,
      headers:{authorization:`Bearer ${c2.token}`},
    });
    expect(otherCust.statusCode).toBe(403);

    const crossLoc=await app.inject({
      method:'POST',
      url:`/api/riders/${r2.id}/location`,
      headers:{authorization:`Bearer ${r1.token}`},
      payload:{lat:22.57,lng:88.36},
    });
    expect(crossLoc.statusCode).toBe(403);

    const custReady=await app.inject({
      method:'POST',
      url:`/api/orders/${orderId}/status`,
      headers:{authorization:`Bearer ${c1.token}`},
      payload:{status:'READY'},
    });
    expect([403,409]).toContain(custReady.statusCode);
    expect(custReady.json()).toMatchObject({error:{code:expect.any(String),request_id:expect.any(String)}});
  });
});
