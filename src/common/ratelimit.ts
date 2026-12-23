import type {FastifyReply,FastifyRequest} from 'fastify';
import {redis} from '../redis/index.js';
import {REDIS_KEYS} from '../redis/keys.js';
import {verifyJwt,type AuthUser} from './auth.js';
import {AppError} from './errors.js';
import {logger} from './logger.js';

const SLIDING_WINDOW_LUA=`
local key=KEYS[1]
local now=tonumber(ARGV[1])
local window=tonumber(ARGV[2])
local limit=tonumber(ARGV[3])
local member=ARGV[4]
redis.call('ZREMRANGEBYSCORE',key,'-inf',now-window)
local count=redis.call('ZCARD',key)
if count>=limit then
  local oldest=redis.call('ZRANGE',key,0,0,'WITHSCORES')
  local reset_ms=window
  if oldest[2] then
    reset_ms=math.max(1000,(tonumber(oldest[2])+window)-now)
  end
  return {0,0,reset_ms}
end
redis.call('ZADD',key,now,member)
redis.call('PEXPIRE',key,window+1000)
return {1,limit-count-1,window}
`;

interface LimitRule{
  scope:string;
  id:string;
  limit:number;
  windowMs:number;
}

function tryDecodeUser(req:FastifyRequest):AuthUser|null{
  const auth=req.headers.authorization;
  if(!auth||!auth.startsWith('Bearer '))return null;
  const token=auth.slice(7).trim();
  if(!token)return null;
  try{
    return verifyJwt(token);
  }catch{
    return null;
  }
}

function resolveRule(req:FastifyRequest):LimitRule|null{
  if(req.method==='OPTIONS')return null;
  const route=req.routeOptions?.url??req.url.split('?')[0]??'';
  if(
    route==='/'||
    route==='/health'||
    route==='/ready'||
    route==='/metrics'||
    route==='/docs'||
    route.startsWith('/docs/')||
    route==='/api/orders/:id/track'||
    route==='/api/ops/stream'||
    !route.startsWith('/api/')
  ){
    return null;
  }

  const user=tryDecodeUser(req);
  const ip=req.ip||'unknown';
  const params=req.params as {id?:string}|undefined;

  if(route==='/api/riders/:id/location'){
    return{scope:'loc',id:params?.id??user?.riderId??ip,limit:120,windowMs:60_000};
  }
  if(route==='/api/support/ask'){
    return{scope:'support',id:user?.userId??ip,limit:30,windowMs:60_000};
  }
  if(route==='/api/auth/login'||route==='/api/auth/register'){
    return{scope:'auth',id:ip,limit:60,windowMs:60_000};
  }
  if(route==='/api/payments/webhook'){
    return{scope:'webhook',id:ip,limit:2000,windowMs:60_000};
  }
  if(route==='/api/eval/actors'){
    return{scope:'eval',id:ip,limit:120,windowMs:60_000};
  }
  if(route==='/api/orders'&&req.method==='POST'){
    return{scope:'orders',id:user?.userId??ip,limit:600,windowMs:60_000};
  }
  return{scope:'api',id:user?.userId??ip,limit:1200,windowMs:60_000};
}

export async function rateLimitHook(req:FastifyRequest,reply:FastifyReply){
  const rule=resolveRule(req);
  if(!rule)return;

  const nowMs=Date.now();
  let res:[number,number,number]|null=null;
  try{
    res=await redis.eval(
      SLIDING_WINDOW_LUA,
      1,
      REDIS_KEYS.rateLimit(rule.scope,rule.id),
      nowMs,
      rule.windowMs,
      rule.limit,
      `${nowMs}-${req.id}`,
    ) as [number,number,number];
  }catch(err){
    logger.warn({err,scope:rule.scope},'rate limiter error, failing open');
    return;
  }

  const allowed=Number(res[0])===1;
  const remaining=Math.max(0,Number(res[1]??0));
  const resetSec=Math.max(1,Math.ceil(Number(res[2]??rule.windowMs)/1000));
  reply.header('RateLimit-Limit',String(rule.limit));
  reply.header('RateLimit-Remaining',String(remaining));
  reply.header('RateLimit-Reset',String(resetSec));

  if(!allowed){
    reply.header('Retry-After',String(resetSec));
    throw new AppError(429,'RATE_LIMITED','Too many requests, please retry later',{
      retry_after_sec:resetSec,
      scope:rule.scope,
    });
  }
}
