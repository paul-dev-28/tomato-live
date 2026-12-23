import {Queue,type ConnectionOptions} from 'bullmq';
import {env} from '../../config/env.js';

export const DISPATCH_QUEUE='dispatch-assign';
export const TIMEOUT_QUEUE='dispatch-timeout';

export interface DispatchJobData{
  orderId:string;
  dispatchVersion:number;
  attemptNo:number;
  retryCount:number;
}

export interface TimeoutJobData{
  offerId:string;
  orderId:string;
  riderId:string;
  dispatchVersion:number;
}

export function getBullConnection():ConnectionOptions{
  const u=new URL(env.REDIS_URL);
  const dbPath=u.pathname.replace('/','');
  return{
    host:u.hostname,
    port:u.port?Number(u.port):6379,
    ...(u.username?{username:decodeURIComponent(u.username)}:{}),
    ...(u.password?{password:decodeURIComponent(u.password)}:{}),
    ...(dbPath?{db:Number(dbPath)}:{}),
    ...(u.protocol==='rediss:'?{tls:{}}:{}),
    maxRetriesPerRequest:null,
  };
}

const connection=getBullConnection();

export const dispatchQueue=new Queue<DispatchJobData>(DISPATCH_QUEUE,{
  connection,
  defaultJobOptions:{
    attempts:3,
    backoff:{type:'exponential',delay:1000},
    removeOnComplete:1000,
    removeOnFail:500,
  },
});

export const timeoutQueue=new Queue<TimeoutJobData>(TIMEOUT_QUEUE,{
  connection,
  defaultJobOptions:{
    attempts:3,
    backoff:{type:'exponential',delay:500},
    removeOnComplete:1000,
    removeOnFail:500,
  },
});

export async function closeQueues(){
  await Promise.allSettled([dispatchQueue.close(),timeoutQueue.close()]);
}
