const { Pool } = require('pg');

const shardCount = Number.parseInt(process.argv[2] || process.env.SHARD_COUNT || '3', 10);
if (!Number.isInteger(shardCount) || shardCount < 1 || shardCount > 3) {
  console.error('Gunakan: node seed.js 1|2|3');
  process.exit(1);
}

const ports = [5433, 5434, 5435];
const pools = ports.map((port) => new Pool({
  host: '127.0.0.1', port, database: 'shopdb', user: 'shopuser', password: 'shoppass',
  max: 2, connectionTimeoutMillis: 3000
}));

const names = ['Alya', 'Bima', 'Citra', 'Dani', 'Eka', 'Fajar', 'Gita', 'Hana', 'Indra', 'Jihan', 'Kevin', 'Laras', 'Miko', 'Nadia', 'Oki', 'Putri', 'Raka', 'Salsa', 'Tio', 'Vina', 'Wahyu', 'Yuni', 'Zaki', 'Anisa', 'Bagas', 'Dewi', 'Farhan', 'Intan', 'Rizky', 'Sinta'];
const cities = ['Sukabumi', 'Bandung', 'Bogor', 'Jakarta', 'Cianjur'];
const products = [
  [1, 'Kaos Polos', 65000, 40], [2, 'Totebag', 35000, 25], [3, 'Botol Minum', 48000, 30],
  [4, 'Notebook', 22000, 60], [5, 'Headset', 89000, 15], [6, 'Mouse Wireless', 75000, 18]
];

async function main() {
  try {
    for (let i = 0; i < pools.length; i++) {
      const pool = pools[i];
      await pool.query('TRUNCATE TABLE orders, accounts, customers, products, saga_log RESTART IDENTITY CASCADE');
      // Produk disalin ke setiap database sebagai data referensi yang direplikasi.
      for (const [id, name, price, stock] of products) {
        await pool.query(
          'INSERT INTO products (id, name, price, stock) VALUES ($1, $2, $3, $4)',
          [id, name, price, stock]
        );
      }
    }

    for (let id = 1; id <= names.length; id++) {
      const targetShard = (id - 1) % shardCount;
      const pool = pools[targetShard];
      const name = names[id - 1];
      await pool.query(
        'INSERT INTO customers (id, name, email, city) VALUES ($1, $2, $3, $4)',
        [id, name, `customer${id}@example.test`, cities[(id - 1) % cities.length]]
      );
      await pool.query(
        'INSERT INTO accounts (customer_id, balance) VALUES ($1, $2)',
        [id, 1000000 + id * 10000]
      );
      await pool.query(
        'INSERT INTO orders (customer_id, total, status) VALUES ($1, $2, $3)',
        [id, 50000 + id * 2500, 'PAID']
      );
    }

    console.log(`Seed berhasil. Konfigurasi aktif: ${shardCount} shard.`);
    console.log('Pelanggan, akun, dan pesanan dibagi berdasarkan (customer_id - 1) % jumlah_shard.');
    console.log('Enam produk direplikasi ke ketiga database PostgreSQL.');
  } catch (error) {
    console.error('Seed gagal:', error.message);
    process.exitCode = 1;
  } finally {
    await Promise.all(pools.map((pool) => pool.end()));
  }
}

main();
