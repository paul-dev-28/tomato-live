import {logger} from './common/logger.js';
import {pool,closeDb} from './db/index.js';
import {redis,closeRedis} from './redis/index.js';
import {flushDirtyLocations,startRiderLoops} from './modules/riders/riders.worker.js';
import {closeQueues} from './modules/dispatch/queues.js';
import {startDispatchWorkers} from './modules/dispatch/dispatch.worker.js';

let closing=false;
const keepAlive=setInterval(()=>{},60000);
await pool.query('SELECT 1');
await redis.ping();
const stopRiderLoops=startRiderLoops();
const stopDispatchWorkers=startDispatchWorkers();

async function shutdown(signal:string){
  if(closing)return;
  closing=true;
  clearInterval(keepAlive);
  stopRiderLoops();
  logger.info({signal},'shutting down worker');
  try{
    await stopDispatchWorkers();
    await closeQueues();
    await flushDirtyLocations();
    await closeRedis();
    await closeDb();
    process.exit(0);
  }catch(err){
    logger.error({err},'worker shutdown failed');
    process.exit(1);
  }
}

process.on('SIGINT',()=>void shutdown('SIGINT'));
process.on('SIGTERM',()=>void shutdown('SIGTERM'));

logger.info('worker booted (postgres, redis, rider loops & dispatch workers ready)');
