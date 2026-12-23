import 'dotenv/config';
import {z} from 'zod';

const envSchema=z.object({
  NODE_ENV:z.enum(['development','test','production']).default('development'),
  PORT:z.coerce.number().int().positive().default(3000),
  HOST:z.string().min(1).default('0.0.0.0'),
  LOG_LEVEL:z.enum(['fatal','error','warn','info','debug','trace']).default('info'),
  DOMAIN:z.string().min(1).default('localhost'),
  DATABASE_URL:z.string().min(1),
  REDIS_URL:z.string().min(1),
  JWT_SECRET:z.string().min(16),
  JWT_EXPIRES_IN:z.string().min(1).default('24h'),
  ENABLE_EVAL_HOOKS:z.enum(['true','false']).default('false').transform(v=>v==='true'),
  PAYMENT_WEBHOOK_SECRET:z.string().min(1),
  PAYMENT_WEBHOOK_TOLERANCE_SEC:z.coerce.number().int().positive().default(300),
  GEMINI_API_KEY:z.string().default(''),
  GEMINI_MODEL:z.string().min(1).default('gemini-3.5-flash-lite'),
  RIDER_OFFLINE_SEC:z.coerce.number().int().positive().default(60),
  OFFER_TIMEOUT_SEC:z.coerce.number().int().positive().default(30),
  OUTBOX_POLL_MS:z.coerce.number().int().positive().default(500),
  HEARTBEAT_SWEEP_MS:z.coerce.number().int().positive().default(3000),
  LOCATION_FLUSH_MS:z.coerce.number().int().positive().default(10000),
});

const parsed=envSchema.safeParse(process.env);
if(!parsed.success){
  const msg=parsed.error.issues.map(i=>`${i.path.join('.')}: ${i.message}`).join('\n');
  throw new Error(`Invalid environment variables:\n${msg}`);
}

export const env=parsed.data;
export type Env=typeof env;
