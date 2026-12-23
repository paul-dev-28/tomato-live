import {env} from './config/env.js';
import {logger} from './common/logger.js';
import {buildApp} from './app.js';
import {closeDb} from './db/index.js';
import {closeRedis} from './redis/index.js';
import {closeQueues} from './modules/dispatch/queues.js';

const app=await buildApp();
let closing=false;

async function shutdown(signal:string){
  if(closing)return;
  closing=true;
  logger.info({signal},'shutting down api');
  try{
    await app.close();
    await closeQueues();
    await closeRedis();
    await closeDb();
    process.exit(0);
  }catch(err){
    logger.error({err},'shutdown failed');
    process.exit(1);
  }
}

process.on('SIGINT',()=>void shutdown('SIGINT'));
process.on('SIGTERM',()=>void shutdown('SIGTERM'));

await app.listen({port:env.PORT,host:env.HOST});
logger.info(`api listening on http://${env.HOST}:${env.PORT} (docs at /docs)`);
