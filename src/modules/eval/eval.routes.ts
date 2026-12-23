import crypto from 'node:crypto';
import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {env} from '../../config/env.js';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {AppError} from '../../common/errors.js';
import {signJwt} from '../../common/auth.js';

const evalActorsBody=z.object({
  riders:z.number().int().min(0).max(500).default(0),
  restaurants:z.number().int().min(0).max(200).default(0),
  customers:z.number().int().min(0).max(500).default(0),
  near:z.object({
    lat:z.number().min(-90).max(90),
    lng:z.number().min(-180).max(180),
  }),
  rider_capacity:z.number().int().min(1).max(10).default(2),
});

const evalActorsOut=z.object({
  riders:z.array(z.object({id:z.string().uuid(),token:z.string(),capacity:z.number().int()})),
  restaurants:z.array(z.object({id:z.string().uuid(),token:z.string()})),
  customers:z.array(z.object({id:z.string().uuid(),token:z.string()})),
});

export async function evalRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.post('/api/eval/actors',{
    schema:{
      tags:['eval'],
      summary:'Spawn isolated test actors near coordinates (ENABLE_EVAL_HOOKS=true)',
      body:evalActorsBody,
      response:{200:evalActorsOut},
    },
  },async(req)=>{
    if(!env.ENABLE_EVAL_HOOKS)throw new AppError(404,'NOT_FOUND','Eval hooks are disabled');
    const {riders:nRiders,restaurants:nRestaurants,customers:nCustomers,near,rider_capacity}=req.body;
    const tag=crypto.randomBytes(6).toString('hex');
    const disabledHash='!eval:no-password-login';
    const nowMs=Date.now();
    const nowIso=new Date(nowMs).toISOString();

    const ridersOut:{id:string;token:string;capacity:number}[]=[];
    const restaurantsOut:{id:string;token:string}[]=[];
    const customersOut:{id:string;token:string}[]=[];

    const client=await pool.connect();
    try{
      await client.query('BEGIN');

      if(nRiders>0){
        const uIds:string[]=[];
        const emails:string[]=[];
        const hashes:string[]=[];
        const roles:string[]=[];
        const names:string[]=[];
        const rIds:string[]=[];
        const caps:number[]=[];
        const lats:number[]=[];
        const lngs:number[]=[];
        for(let i=0;i<nRiders;i++){
          const uid=crypto.randomUUID();
          const rid=crypto.randomUUID();
          uIds.push(uid);
          rIds.push(rid);
          emails.push(`eval-rider-${tag}-${i}@tomato.test`);
          hashes.push(disabledHash);
          roles.push('RIDER');
          names.push(`Eval Rider ${i}`);
          caps.push(rider_capacity);
          lats.push(near.lat);
          lngs.push(near.lng);
          ridersOut.push({id:rid,token:signJwt({userId:uid,role:'RIDER',riderId:rid}),capacity:rider_capacity});
        }
        await client.query(
          'INSERT INTO users(id,email,password_hash,role,name) SELECT * FROM unnest($1::uuid[],$2::text[],$3::text[],$4::text[],$5::text[])',
          [uIds,emails,hashes,roles,names],
        );
        await client.query(
          `INSERT INTO riders(id,user_id,capacity,active_order_count,is_online,last_lat,last_lng,last_seen_at)
           SELECT rid,uid,cap,0,TRUE,lat,lng,$6::timestamptz
           FROM unnest($1::uuid[],$2::uuid[],$3::int[],$4::float8[],$5::float8[]) AS t(rid,uid,cap,lat,lng)`,
          [rIds,uIds,caps,lats,lngs,nowIso],
        );
      }

      if(nRestaurants>0){
        const uIds:string[]=[];
        const emails:string[]=[];
        const hashes:string[]=[];
        const roles:string[]=[];
        const names:string[]=[];
        const rsIds:string[]=[];
        const rsNames:string[]=[];
        const lats:number[]=[];
        const lngs:number[]=[];
        for(let i=0;i<nRestaurants;i++){
          const uid=crypto.randomUUID();
          const rsId=crypto.randomUUID();
          uIds.push(uid);
          rsIds.push(rsId);
          emails.push(`eval-rest-${tag}-${i}@tomato.test`);
          hashes.push(disabledHash);
          roles.push('RESTAURANT');
          names.push(`Eval Owner ${i}`);
          rsNames.push(`Eval Restaurant ${i}`);
          lats.push(near.lat);
          lngs.push(near.lng);
          restaurantsOut.push({id:rsId,token:signJwt({userId:uid,role:'RESTAURANT',restaurantId:rsId})});
        }
        await client.query(
          'INSERT INTO users(id,email,password_hash,role,name) SELECT * FROM unnest($1::uuid[],$2::text[],$3::text[],$4::text[],$5::text[])',
          [uIds,emails,hashes,roles,names],
        );
        await client.query(
          'INSERT INTO restaurants(id,owner_id,name,lat,lng) SELECT * FROM unnest($1::uuid[],$2::uuid[],$3::text[],$4::float8[],$5::float8[])',
          [rsIds,uIds,rsNames,lats,lngs],
        );
      }

      if(nCustomers>0){
        const uIds:string[]=[];
        const emails:string[]=[];
        const hashes:string[]=[];
        const roles:string[]=[];
        const names:string[]=[];
        for(let i=0;i<nCustomers;i++){
          const uid=crypto.randomUUID();
          uIds.push(uid);
          emails.push(`eval-cust-${tag}-${i}@tomato.test`);
          hashes.push(disabledHash);
          roles.push('CUSTOMER');
          names.push(`Eval Customer ${i}`);
          customersOut.push({id:uid,token:signJwt({userId:uid,role:'CUSTOMER'})});
        }
        await client.query(
          'INSERT INTO users(id,email,password_hash,role,name) SELECT * FROM unnest($1::uuid[],$2::text[],$3::text[],$4::text[],$5::text[])',
          [uIds,emails,hashes,roles,names],
        );
      }

      await client.query('COMMIT');
    }catch(err){
      await client.query('ROLLBACK');
      throw err;
    }finally{
      client.release();
    }

    if(ridersOut.length>0){
      const pipe=redis.pipeline();
      for(const rd of ridersOut){
        pipe.geoadd(REDIS_KEYS.ridersGeo,near.lng,near.lat,rd.id);
        pipe.zadd(REDIS_KEYS.ridersHeartbeat,nowMs,rd.id);
        pipe.hset(REDIS_KEYS.riderMeta(rd.id),{
          lat:String(near.lat),
          lng:String(near.lng),
          speed_ema:'7',
          last_seen_ms:String(nowMs),
          capacity:String(rd.capacity),
          active_count:'0',
          status:'ONLINE',
        });
      }
      await pipe.exec();
    }

    return{riders:ridersOut,restaurants:restaurantsOut,customers:customersOut};
  });
}
