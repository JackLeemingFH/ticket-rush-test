"""Redis keys and the one atomic script that decides who gets a ticket.

Everything that must never disagree with itself (stock count, who owns which
ticket, and the "this ticket still needs a barcode" job) changes inside a
single Lua script, so Redis applies it as one indivisible step.
"""

import os

import redis.asyncio as redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
TOTAL_TICKETS = int(os.getenv("TOTAL_TICKETS", "500"))

K_REMAINING = "inv:remaining"
K_PENDING = "barcode:pending"        # tickets waiting for a barcode
K_PROCESSING = "barcode:processing"  # tickets the worker is currently chasing
K_DEAD = "barcode:dead"              # vendor said a hard "no" (4xx); needs a human


def k_user(user_id: str) -> str:
    return f"user:{user_id}"


def k_ticket(ticket_id: str) -> str:
    return f"ticket:{ticket_id}"


def k_fail(second: int) -> str:
    return f"fail:{second}"


# KEYS[1] user key, KEYS[2] remaining, KEYS[3] pending queue, KEYS[4] ticket hash
# ARGV[1] new ticket id, ARGV[2] user id
# Returns {1, ticketId} on success (new or existing), {0, ""} when sold out.
CHECKOUT_LUA = """
local existing = redis.call('GET', KEYS[1])
if existing then
  return {1, existing}
end
local left = tonumber(redis.call('GET', KEYS[2]) or '0')
if left <= 0 then
  return {0, ''}
end
redis.call('DECR', KEYS[2])
redis.call('SET', KEYS[1], ARGV[1])
redis.call('HSET', KEYS[4], 'userId', ARGV[2])
redis.call('LPUSH', KEYS[3], ARGV[1])
return {1, ARGV[1]}
"""


def client() -> redis.Redis:
    return redis.from_url(REDIS_URL, decode_responses=True, max_connections=200)
