import {Pool} from 'pg';
import {drizzle} from 'drizzle-orm/node-postgres';
import {env} from '../config/env.js';

export const pool=new Pool({
  connectionString:env.DATABASE_URL,
  max:20,
  idleTimeoutMillis:30000,
  connectionTimeoutMillis:5000,
});

export const db=drizzle(pool);

export async function closeDb(){
  await pool.end();
}
