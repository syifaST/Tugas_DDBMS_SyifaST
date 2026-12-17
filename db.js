const { Pool } = require('pg');

const shardCount = Number.parseInt(process.env.SHARD_COUNT || '3', 10);
if (!Number.isInteger(shardCount) || shardCount < 1 || shardCount > 3) {
  throw new Error('SHARD_COUNT harus bernilai 1, 2, atau 3.');
}

const configs = [5433, 5434, 5435].map((port, index) => ({
  host: process.env.DB_HOST || '127.0.0.1',
  port,
  database: 'shopdb',
  user: 'shopuser',
  password: 'shoppass',
  max: 5,
  idleTimeoutMillis: 10000,
  connectionTimeoutMillis: 3000,
  application_name: `distributed-shop-shard-${index + 1}`
}));

const pools = configs.map((config) => new Pool(config));

function shardIndexForCustomer(customerId) {
  const id = Number(customerId);
  if (!Number.isSafeInteger(id) || id < 1) {
    throw new Error('customer_id harus berupa bilangan bulat positif.');
  }
  return (id - 1) % shardCount;
}

async function closePools() {
  await Promise.all(pools.map((pool) => pool.end()));
}

module.exports = { pools, shardCount, shardIndexForCustomer, closePools };
