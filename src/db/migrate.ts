import fs from 'node:fs/promises';
import path from 'node:path';
import {pool,closeDb} from './index.js';
import {logger} from '../common/logger.js';

async function migrate(){
  await pool.query(`
    CREATE TABLE IF NOT EXISTS schema_migrations(
      name TEXT PRIMARY KEY,
      applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
  `);
  const dir=path.resolve('src/db/migrations');
  const files=(await fs.readdir(dir)).filter(f=>f.endsWith('.sql')).sort();
  for(const file of files){
    const {rowCount}=await pool.query('SELECT 1 FROM schema_migrations WHERE name=$1',[file]);
    if(rowCount&&rowCount>0)continue;
    const sql=await fs.readFile(path.join(dir,file),'utf8');
    const client=await pool.connect();
    try{
      await client.query('BEGIN');
      await client.query(sql);
      await client.query('INSERT INTO schema_migrations(name) VALUES($1)',[file]);
      await client.query('COMMIT');
      logger.info({file},'migration applied');
    }catch(err){
      await client.query('ROLLBACK');
      throw err;
    }finally{
      client.release();
    }
  }
}

migrate()
  .then(()=>logger.info('migrations complete'))
  .catch(err=>{
    logger.error({err},'migration failed');
    process.exitCode=1;
  })
  .finally(()=>closeDb());
