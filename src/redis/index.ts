import {Redis} from 'ioredis';
import {env} from '../config/env.js';

export const redis=new Redis(env.REDIS_URL,{
  maxRetriesPerRequest:null,
  enableReadyCheck:true,
});

export const redisSub=new Redis(env.REDIS_URL,{
  maxRetriesPerRequest:null,
  enableReadyCheck:true,
});

export async function closeRedis(){
  await Promise.allSettled([redis.quit(),redisSub.quit()]);
}
