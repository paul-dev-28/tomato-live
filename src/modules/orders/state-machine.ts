import type {Role} from '../../common/auth.js';
import {AppError} from '../../common/errors.js';

export const ORDER_STATUSES=['PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED'] as const;
export type OrderStatus=(typeof ORDER_STATUSES)[number];
export type PaymentStatus='PENDING'|'PAID'|'FAILED'|'REFUNDED';

const TRANSITIONS:Record<OrderStatus,readonly OrderStatus[]>={
  PLACED:['ACCEPTED','CANCELLED'],
  ACCEPTED:['READY','CANCELLED'],
  READY:['PICKED_UP','CANCELLED'],
  PICKED_UP:['DELIVERED'],
  DELIVERED:[],
  CANCELLED:[],
};

export function assertTransition(from:OrderStatus,to:OrderStatus,paymentStatus:PaymentStatus,role:Role){
  if(!TRANSITIONS[from].includes(to)){
    throw new AppError(409,'INVALID_TRANSITION',`Cannot transition order from ${from} to ${to}`);
  }
  if(to==='ACCEPTED'){
    if(role!=='RESTAURANT'&&role!=='ADMIN')throw new AppError(403,'FORBIDDEN','Only restaurant or admin can accept orders');
    if(paymentStatus!=='PAID')throw new AppError(409,'PAYMENT_REQUIRED','Order cannot be accepted before payment succeeds');
    return;
  }
  if(to==='READY'){
    if(role!=='RESTAURANT'&&role!=='ADMIN')throw new AppError(403,'FORBIDDEN','Only restaurant or admin can mark order READY');
    return;
  }
  if(to==='PICKED_UP'||to==='DELIVERED'){
    if(role!=='RIDER'&&role!=='ADMIN')throw new AppError(403,'FORBIDDEN',`Only assigned rider or admin can mark order ${to}`);
    return;
  }
  if(to==='CANCELLED'){
    if(role==='CUSTOMER'&&from!=='PLACED'&&from!=='ACCEPTED'){
      throw new AppError(409,'CANCEL_WINDOW_CLOSED','Customer can only cancel before order is READY');
    }
    if(role==='RIDER')throw new AppError(403,'FORBIDDEN','Riders cannot cancel orders');
  }
}
