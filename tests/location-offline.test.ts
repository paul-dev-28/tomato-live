import {afterAll,beforeAll,describe,expect,it} from 'vitest';
import type {FastifyInstance} from 'fastify';
import {buildApp} from '../src/app.js';
import {closeDb,pool} from '../src/db/index.js';
import {closeRedis,redis} from '../src/redis/index.js';
import {REDIS_KEYS} from '../src/redis/keys.js';
import {closeQueues} from '../src/modules/dispatch/queues.js';
import {sweepOfflineRiders} from '../src/modules/riders/riders.worker.js';
import {spawnActors} from './helpers.js';

describe('M3 Redis GEO location store & 60s offline detection',()=>{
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

  it('orders nearest riders accurately, rejects stale pings, and marks silent riders offline',async()=>{
    const base={lat:19.076,lng:72.8777};
    const actors=await spawnActors(app,{riders:2,restaurants:0,customers:0,near:base});
    const nearRider=actors.riders[0]!;
    const farRider=actors.riders[1]!;
    const tNow=Date.now();

    const p1=await app.inject({
      method:'POST',
      url:`/api/riders/${nearRider.id}/location`,
      headers:{authorization:`Bearer ${nearRider.token}`},
      payload:{lat:19.0762,lng:72.8779,ts:tNow},
    });
    expect(p1.statusCode).toBe(200);

    const stalePing=await app.inject({
      method:'POST',
      url:`/api/riders/${nearRider.id}/location`,
      headers:{authorization:`Bearer ${nearRider.token}`},
      payload:{lat:19.2,lng:72.99,ts:tNow-10000},
    });
    expect((stalePing.json() as {stale:boolean}).stale).toBe(true);

    await app.inject({
      method:'POST',
      url:`/api/riders/${farRider.id}/location`,
      headers:{authorization:`Bearer ${farRider.token}`},
      payload:{lat:19.095,lng:72.89,ts:tNow},
    });

    const geo=await redis.geosearch(
      REDIS_KEYS.ridersGeo,
      'FROMLONLAT',base.lng,base.lat,
      'BYRADIUS',5,'km','ASC','COUNT',2,
    ) as string[];
    expect(geo[0]).toBe(nearRider.id);

    const staleMs=Date.now()-75_000;
    await redis.zadd(REDIS_KEYS.ridersHeartbeat,staleMs,nearRider.id);
    await redis.hset(REDIS_KEYS.riderMeta(nearRider.id),'last_seen_ms',String(staleMs));
    await pool.query('UPDATE riders SET last_seen_at=to_timestamp($2/1000.0) WHERE id=$1',[nearRider.id,staleMs]);

    const evicted=await sweepOfflineRiders();
    expect(evicted).toBeGreaterThanOrEqual(1);

    const dbRes=await pool.query<{is_online:boolean}>('SELECT is_online FROM riders WHERE id=$1',[nearRider.id]);
    expect(dbRes.rows[0]?.is_online).toBe(false);
    const metaStatus=await redis.hget(REDIS_KEYS.riderMeta(nearRider.id),'status');
    expect(metaStatus).toBe('OFFLINE');
  });
});
