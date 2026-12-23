import pino from 'pino';
import {env} from '../config/env.js';

export const logger=pino({
  level:env.LOG_LEVEL,
  redact:['req.headers.authorization','req.headers["x-signature"]','*.password','*.token'],
  base:{service:'tomato-live'},
});
