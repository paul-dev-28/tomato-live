import fs from 'node:fs/promises';
import path from 'node:path';
import type {FastifyInstance} from 'fastify';
import type {ZodTypeProvider} from '@fastify/type-provider-zod';
import {z} from 'zod';
import {pool} from '../../db/index.js';
import {redis} from '../../redis/index.js';
import {REDIS_KEYS} from '../../redis/keys.js';
import {AppError} from '../../common/errors.js';
import {requireRoles} from '../../common/auth.js';
import {subscribeChannel} from '../tracking/pubsub.js';
import {DISPATCH_QUEUE,TIMEOUT_QUEUE,dispatchQueue,timeoutQueue} from '../dispatch/queues.js';
import {toolClassifyDelayReason,type DelayReason} from '../support/support.tools.js';

const readySchema=z.object({
  status:z.enum(['ready','degraded']),
  postgres:z.enum(['ok','down']),
  redis:z.enum(['ok','down']),
});

const dlqRetryParams=z.object({
  queue:z.enum([DISPATCH_QUEUE,TIMEOUT_QUEUE]),
  jobId:z.string().min(1).max(200),
});

let cachedRadarHtml:string|null=null;

export async function opsRoutes(app:FastifyInstance){
  const r=app.withTypeProvider<ZodTypeProvider>();

  r.get('/',{schema:{hide:true}},async(_req,reply)=>{
    if(!cachedRadarHtml||process.env['NODE_ENV']!=='production'){
      cachedRadarHtml=await fs.readFile(path.resolve('public/index.html'),'utf8');
    }
    return reply.type('text/html; charset=utf-8').send(cachedRadarHtml);
  });

  r.get('/health',{
    schema:{
      tags:['ops'],
      summary:'Liveness probe',
      response:{
        200:z.object({
          status:z.literal('ok'),
          uptime_sec:z.number(),
          timestamp:z.string(),
        }),
      },
    },
  },async()=>({
    status:'ok' as const,
    uptime_sec:Math.floor(process.uptime()),
    timestamp:new Date().toISOString(),
  }));

  r.get('/ready',{
    schema:{
      tags:['ops'],
      summary:'Readiness probe (Postgres & Redis)',
      response:{200:readySchema,503:readySchema},
    },
  },async(_req,reply)=>{
    let postgres:'ok'|'down'='down';
    let redisState:'ok'|'down'='down';
    try{
      await pool.query('SELECT 1');
      postgres='ok';
    }catch{}
    try{
      const pong=await redis.ping();
      if(pong==='PONG')redisState='ok';
    }catch{}
    const ok=postgres==='ok'&&redisState==='ok';
    return reply.code(ok?200:503).send({
      status:ok?'ready':'degraded',
      postgres,
      redis:redisState,
    });
  });

  r.get('/metrics',{
    schema:{
      tags:['ops'],
      summary:'Prometheus metrics',
    },
  },async(_req,reply)=>{
    const [ordRes,rdRes,offRes,outboxRes,assignCounts,timeoutCounts]=await Promise.all([
      pool.query<{status:string;cnt:string}>('SELECT status,COUNT(*) AS cnt FROM orders GROUP BY status'),
      pool.query<{online:string;total:string;busy:string;max_surge:string}>(
        `SELECT
           COUNT(*) FILTER(WHERE is_online=TRUE) AS online,
           COUNT(*) AS total,
           COUNT(*) FILTER(WHERE active_order_count>0) AS busy,
           COALESCE((SELECT MAX(surge_multiplier) FROM orders WHERE status IN('PLACED','ACCEPTED','READY','PICKED_UP')),1.0) AS max_surge
         FROM riders`,
      ),
      pool.query<{status:string;cnt:string}>('SELECT status,COUNT(*) AS cnt FROM dispatch_offers GROUP BY status'),
      pool.query<{pending:string}>('SELECT COUNT(*) AS pending FROM dispatch_outbox WHERE published_at IS NULL'),
      dispatchQueue.getJobCounts('waiting','active','delayed','failed','completed'),
      timeoutQueue.getJobCounts('waiting','active','delayed','failed','completed'),
    ]);

    const lines:string[]=[
      '# HELP tomato_orders_total Orders grouped by status',
      '# TYPE tomato_orders_total gauge',
    ];
    for(const row of ordRes.rows){
      lines.push(`tomato_orders_total{status="${row.status}"} ${Number(row.cnt)}`);
    }
    const rd=rdRes.rows[0];
    lines.push(
      '# HELP tomato_riders_online Currently online riders',
      '# TYPE tomato_riders_online gauge',
      `tomato_riders_online ${Number(rd?.online??0)}`,
      '# HELP tomato_riders_total Total registered riders',
      '# TYPE tomato_riders_total gauge',
      `tomato_riders_total ${Number(rd?.total??0)}`,
      '# HELP tomato_riders_busy Riders carrying at least 1 order',
      '# TYPE tomato_riders_busy gauge',
      `tomato_riders_busy ${Number(rd?.busy??0)}`,
      '# HELP tomato_surge_max_multiplier Highest active order surge multiplier',
      '# TYPE tomato_surge_max_multiplier gauge',
      `tomato_surge_max_multiplier ${Number(rd?.max_surge??1)}`,
      '# HELP tomato_outbox_pending Unpublished dispatch outbox rows',
      '# TYPE tomato_outbox_pending gauge',
      `tomato_outbox_pending ${Number(outboxRes.rows[0]?.pending??0)}`,
      '# HELP tomato_offers_total Dispatch offers grouped by status',
      '# TYPE tomato_offers_total gauge',
    );
    for(const row of offRes.rows){
      lines.push(`tomato_offers_total{status="${row.status}"} ${Number(row.cnt)}`);
    }
    lines.push(
      '# HELP tomato_queue_jobs BullMQ job counts by queue and state',
      '# TYPE tomato_queue_jobs gauge',
    );
    for(const [k,v] of Object.entries(assignCounts)){
      lines.push(`tomato_queue_jobs{queue="${DISPATCH_QUEUE}",state="${k}"} ${Number(v??0)}`);
    }
    for(const [k,v] of Object.entries(timeoutCounts)){
      lines.push(`tomato_queue_jobs{queue="${TIMEOUT_QUEUE}",state="${k}"} ${Number(v??0)}`);
    }
    const mem=process.memoryUsage();
    lines.push(
      '# HELP tomato_api_uptime_seconds Process uptime seconds',
      '# TYPE tomato_api_uptime_seconds gauge',
      `tomato_api_uptime_seconds ${Math.floor(process.uptime())}`,
      '# HELP tomato_api_rss_bytes Process RSS memory bytes',
      '# TYPE tomato_api_rss_bytes gauge',
      `tomato_api_rss_bytes ${mem.rss}`,
      '',
    );
    return reply.header('content-type','text/plain; version=0.0.4; charset=utf-8').send(lines.join('\n'));
  });

  r.get('/api/ops/snapshot',{
    schema:{
      tags:['ops'],
      summary:'Read-only anonymized operational snapshot for Live Dispatch Radar',
    },
  },async()=>{
    const [countsRes,ridersRes,restRes,ordersRes,eventsRes,batchedRes,doubleRes]=await Promise.all([
      pool.query<{status:string;cnt:string}>('SELECT status,COUNT(*) AS cnt FROM orders GROUP BY status'),
      pool.query<{
        id:string;is_online:boolean;capacity:number;active_order_count:number;
        last_lat:number|null;last_lng:number|null;speed_ema_mps:number;
      }>(
        `SELECT id,is_online,capacity,active_order_count,last_lat,last_lng,speed_ema_mps
         FROM riders
         ORDER BY is_online DESC,last_seen_at DESC NULLS LAST
         LIMIT 250`,
      ),
      pool.query<{id:string;name:string;lat:number;lng:number}>(
        'SELECT id,name,lat,lng FROM restaurants ORDER BY created_at DESC LIMIT 100',
      ),
      pool.query<{
        id:string;restaurant_id:string;rider_id:string|null;batch_id:string|null;
        status:string;dispatch_state:string;delivery_lat:number;delivery_lng:number;
        eta_sec:number|null;surge_multiplier:number;updated_at:Date;
      }>(
        `SELECT id,restaurant_id,rider_id,batch_id,status,dispatch_state,
                delivery_lat,delivery_lng,eta_sec,surge_multiplier,updated_at
         FROM orders
         WHERE status IN('PLACED','ACCEPTED','READY','PICKED_UP')
         ORDER BY updated_at DESC
         LIMIT 200`,
      ),
      pool.query<{
        order_id:string;event_type:string;from_status:string|null;to_status:string|null;created_at:Date;
      }>(
        `SELECT order_id,event_type,from_status,to_status,created_at
         FROM order_events
         ORDER BY id DESC
         LIMIT 30`,
      ),
      pool.query<{cnt:string}>('SELECT COUNT(*) AS cnt FROM orders WHERE batch_id IS NOT NULL'),
      pool.query<{cnt:string}>(
        `SELECT COUNT(*) AS cnt FROM(
           SELECT order_id FROM dispatch_offers WHERE status='ACCEPTED' GROUP BY order_id HAVING COUNT(*)>1
         ) t`,
      ),
    ]);

    const statusCounts:Record<string,number>={PLACED:0,ACCEPTED:0,READY:0,PICKED_UP:0,DELIVERED:0,CANCELLED:0};
    for(const row of countsRes.rows)statusCounts[row.status]=Number(row.cnt);

    const surgeKeys:string[]=[];
    let cursor='0';
    do{
      const [nextCursor,batch]=await redis.scan(cursor,'MATCH','surge:cell:*','COUNT',100);
      cursor=nextCursor;
      for(const k of batch){
        surgeKeys.push(k);
        if(surgeKeys.length>=50)break;
      }
    }while(cursor!=='0'&&surgeKeys.length<50);
    const surgeCells:{cell:string;waiting_orders:number;free_riders:number;ratio:number;multiplier:number}[]=[];
    if(surgeKeys.length>0){
      const pipe=redis.pipeline();
      const slice=surgeKeys.slice(0,50);
      for(const k of slice)pipe.hgetall(k);
      const res=await pipe.exec();
      for(let i=0;i<slice.length;i++){
        const entry=res?.[i];
        if(!entry||entry[0])continue;
        const h=entry[1] as Record<string,string>;
        surgeCells.push({
          cell:slice[i]!.replace('surge:cell:',''),
          waiting_orders:Number(h['waiting_orders']??0),
          free_riders:Number(h['free_riders']??0),
          ratio:Number(h['ratio']??0),
          multiplier:Number(h['multiplier']??1),
        });
      }
    }

    return{
      generated_at:new Date().toISOString(),
      status_counts:statusCounts,
      batched_orders:Number(batchedRes.rows[0]?.cnt??0),
      double_assignments:Number(doubleRes.rows[0]?.cnt??0),
      riders:ridersRes.rows.map(rd=>({
        id:rd.id,
        is_online:rd.is_online,
        capacity:rd.capacity,
        active_order_count:rd.active_order_count,
        lat:rd.last_lat,
        lng:rd.last_lng,
        speed_mps:rd.speed_ema_mps,
      })),
      restaurants:restRes.rows,
      active_orders:ordersRes.rows.map(o=>({
        ...o,
        updated_at:o.updated_at.toISOString(),
      })),
      surge_cells:surgeCells,
      recent_events:eventsRes.rows.map(e=>({
        ...e,
        created_at:e.created_at.toISOString(),
      })),
    };
  });

  r.get('/api/ops/stream',{
    schema:{
      tags:['ops'],
      summary:'Read-only SSE ops event stream for Live Dispatch Radar',
    },
  },async(req,reply)=>{
    const unsub=await subscribeChannel(REDIS_KEYS.opsEventsChannel,(raw)=>{
      if(reply.raw.writableEnded)return;
      reply.raw.write(`event: ops\ndata: ${raw}\n\n`);
    });
    reply.hijack();
    reply.raw.writeHead(200,{
      'Content-Type':'text/event-stream; charset=utf-8',
      'Cache-Control':'no-cache, no-transform',
      'Connection':'keep-alive',
      'X-Accel-Buffering':'no',
      'Access-Control-Allow-Origin':'*',
    });
    reply.raw.write(`event: connected\ndata: ${JSON.stringify({ts:new Date().toISOString()})}\n\n`);
    const keepalive=setInterval(()=>{
      if(!reply.raw.writableEnded)reply.raw.write(': keepalive\n\n');
    },15000);
    const cleanup=()=>{
      clearInterval(keepalive);
      unsub();
    };
    req.raw.on('close',cleanup);
    req.raw.on('error',cleanup);
  });

  r.get('/api/ops/delays',{
    preHandler:[requireRoles('ADMIN')],
    schema:{
      tags:['ops'],
      summary:'Aggregated delay classifications across active orders (ADMIN)',
      security:[{bearerAuth:[]}],
    },
  },async()=>{
    const ordRes=await pool.query<{id:string}>(
      `SELECT id FROM orders WHERE status IN('PLACED','ACCEPTED','READY','PICKED_UP') ORDER BY created_at ASC LIMIT 100`,
    );
    const counts:Partial<Record<DelayReason,number>>={};
    const items:{order_id:string;delay_reason:DelayReason;ops_severity:string;evidence:string[]}[]=[];
    for(const row of ordRes.rows){
      const d=await toolClassifyDelayReason(row.id);
      counts[d.delay_reason]=(counts[d.delay_reason]??0)+1;
      if(d.delay_reason!=='ON_TRACK'){
        items.push({
          order_id:row.id,
          delay_reason:d.delay_reason,
          ops_severity:d.ops_severity,
          evidence:d.evidence,
        });
      }
    }
    return{total_checked:ordRes.rows.length,counts,delayed_orders:items};
  });

  r.get('/api/ops/dlq',{
    preHandler:[requireRoles('ADMIN')],
    schema:{
      tags:['ops'],
      summary:'Inspect failed BullMQ dispatch and timeout jobs (ADMIN)',
      security:[{bearerAuth:[]}],
    },
  },async()=>{
    const [assignFailed,timeoutFailed]=await Promise.all([
      dispatchQueue.getFailed(0,50),
      timeoutQueue.getFailed(0,50),
    ]);
    const mapJob=(queue:string,j:{id?:string;name:string;attemptsMade:number;failedReason?:string;timestamp?:number;data:unknown})=>({
      queue,
      job_id:j.id??null,
      name:j.name,
      attempts_made:j.attemptsMade,
      failed_reason:j.failedReason??null,
      timestamp:j.timestamp?new Date(j.timestamp).toISOString():null,
      data:j.data,
    });
    return{
      dispatch_assign:assignFailed.map(j=>mapJob(DISPATCH_QUEUE,j)),
      dispatch_timeout:timeoutFailed.map(j=>mapJob(TIMEOUT_QUEUE,j)),
    };
  });

  r.post('/api/ops/dlq/:queue/:jobId/retry',{
    preHandler:[requireRoles('ADMIN')],
    schema:{
      tags:['ops'],
      summary:'Retry a failed BullMQ job from the DLQ (ADMIN)',
      security:[{bearerAuth:[]}],
      params:dlqRetryParams,
    },
  },async(req)=>{
    const q=req.params.queue===DISPATCH_QUEUE?dispatchQueue:timeoutQueue;
    const job=await q.getJob(req.params.jobId);
    if(!job)throw new AppError(404,'JOB_NOT_FOUND','DLQ job not found');
    await job.retry();
    return{retried:true,queue:req.params.queue,job_id:req.params.jobId};
  });
}
