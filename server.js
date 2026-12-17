const express = require('express');
const { randomUUID } = require('node:crypto');
const { pools, shardCount, shardIndexForCustomer, closePools } = require('./db');

const app = express();
const PORT = Number(process.env.PORT || 3000);
app.use(express.json());
app.use(express.static('public'));

async function runInTransaction(pool, work) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    try { await client.query('ROLLBACK'); } catch (_) { /* koneksi mungkin sudah terputus */ }
    throw error;
  } finally {
    client.release();
  }
}

async function ensureProductSagaTable() {
  await pools[0].query(`
    CREATE TABLE IF NOT EXISTS product_saga_log (
      id UUID PRIMARY KEY,
      operation TEXT NOT NULL,
      product_id INTEGER NOT NULL,
      status TEXT NOT NULL,
      before_data JSONB,
      after_data JSONB,
      completed_shards INTEGER[] NOT NULL DEFAULT ARRAY[]::INTEGER[],
      compensated_shards INTEGER[] NOT NULL DEFAULT ARRAY[]::INTEGER[],
      detail TEXT,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
}

async function updateProductSagaLog(sagaId, { status, detail, completedShards, compensatedShards }) {
  await pools[0].query(
    `UPDATE product_saga_log
     SET status = $2, detail = $3, completed_shards = $4,
         compensated_shards = $5, updated_at = NOW()
     WHERE id = $1`,
    [sagaId, status, detail, completedShards, compensatedShards]
  );
}

// Koordinator Saga untuk perubahan katalog yang direplikasi ke semua shard.
// Setiap shard melakukan transaksi lokal; jika satu langkah gagal, shard yang
// sudah berhasil dibalik dengan aksi kompensasi dalam urutan terbalik.
async function runProductSaga({ operation, productId, beforeData, afterData, apply, compensate }) {
  const sagaId = randomUUID();
  const completedShards = [];
  const compensatedShards = [];
  let currentShard = null;

  // Catat niat sebelum perubahan pertama dilakukan (write-ahead log sederhana).
  await pools[0].query(
    `INSERT INTO product_saga_log
      (id, operation, product_id, status, before_data, after_data, detail)
     VALUES ($1, $2, $3, 'STARTED', $4::jsonb, $5::jsonb, $6)`,
    [
      sagaId,
      operation,
      productId,
      beforeData == null ? null : JSON.stringify(beforeData),
      afterData == null ? null : JSON.stringify(afterData),
      `Saga ${operation} produk dimulai.`
    ]
  );

  try {
    for (let index = 0; index < pools.length; index += 1) {
      currentShard = index + 1;
      await apply(index);
      completedShards.push(currentShard);
      await updateProductSagaLog(sagaId, {
        status: 'IN_PROGRESS',
        detail: `Operasi berhasil pada shard ${currentShard}.`,
        completedShards,
        compensatedShards
      });
    }

    await updateProductSagaLog(sagaId, {
      status: 'COMPLETED',
      detail: `Operasi ${operation} berhasil pada seluruh ${pools.length} replika.`,
      completedShards,
      compensatedShards
    });

    return {
      ok: true,
      sagaId,
      status: 'COMPLETED',
      operation,
      productId,
      replicasUpdated: pools.length
    };
  } catch (cause) {
    const compensationErrors = [];

    for (const shardNumber of [...completedShards].reverse()) {
      try {
        await compensate(shardNumber - 1);
        compensatedShards.push(shardNumber);
        await updateProductSagaLog(sagaId, {
          status: 'COMPENSATING',
          detail: `Kompensasi berhasil pada shard ${shardNumber}.`,
          completedShards,
          compensatedShards
        });
      } catch (compensationError) {
        compensationErrors.push({ shard: shardNumber, error: compensationError.message });
      }
    }

    const status = compensationErrors.length ? 'COMPENSATION_FAILED' : 'COMPENSATED';
    const detail = compensationErrors.length
      ? `Operasi gagal pada shard ${currentShard}. Sebagian kompensasi juga gagal: ${JSON.stringify(compensationErrors)}`
      : `Operasi gagal pada shard ${currentShard}: ${cause.message}. Seluruh perubahan sebelumnya berhasil dikompensasi.`;

    try {
      await updateProductSagaLog(sagaId, {
        status,
        detail,
        completedShards,
        compensatedShards
      });
    } catch (logError) {
      compensationErrors.push({ shard: 1, error: `Gagal memperbarui log Saga: ${logError.message}` });
    }

    return {
      ok: false,
      httpStatus: compensationErrors.length ? 500 : 502,
      sagaId,
      status,
      operation,
      productId,
      failedShard: currentShard,
      completedShards,
      compensatedShards,
      compensationErrors,
      error: cause.message,
      message: status === 'COMPENSATED'
        ? 'Operasi gagal; perubahan pada replika yang sudah diproses berhasil dikompensasi.'
        : 'Operasi gagal dan kompensasi belum sepenuhnya berhasil. Perlu pemeriksaan/rekonsiliasi replika.'
    };
  }
}

async function readProductSnapshots(productId) {
  return Promise.all(pools.map(async (pool, index) => {
    const result = await pool.query(
      'SELECT id, name, price, stock FROM products WHERE id = $1',
      [productId]
    );
    return { shard: index + 1, product: result.rows[0] || null };
  }));
}

function validateProductInput({ id, name, price, stock }, requireId = true) {
  if ((requireId && (!Number.isSafeInteger(Number(id)) || Number(id) < 1)) ||
      typeof name !== 'string' || !name.trim() ||
      !Number.isFinite(Number(price)) || Number(price) < 0 ||
      !Number.isInteger(Number(stock)) || Number(stock) < 0) {
    return 'Isi id, name, price, dan stock dengan benar.';
  }
  return null;
}

app.get('/health', (_req, res) => res.json({ status: 'ok', shardCount }));

app.get('/shards/status', async (_req, res) => {
  const states = await Promise.all(pools.map(async (pool, index) => {
    try {
      await pool.query('SELECT 1');
      return { shard: index + 1, status: 'online' };
    } catch (error) {
      return { shard: index + 1, status: 'offline', error: error.message };
    }
  }));
  res.json({ shardCount: pools.length, shards: states });
});

// Letakkan kedua route agregasi sebelum /customers/:id agar 'summary' tidak
// dianggap sebagai nilai customer_id oleh Express.
async function customersSummaryHandler(_req, res) {
  try {
    const parts = await Promise.all(pools.slice(0, shardCount).map((pool) => pool.query(
      'SELECT COUNT(*)::int AS customer_count, COALESCE(SUM(balance), 0)::numeric(14,2) AS total_balance FROM accounts'
    )));
    const customerCount = parts.reduce((sum, item) => sum + item.rows[0].customer_count, 0);
    const totalBalance = parts.reduce((sum, item) => sum + Number(item.rows[0].total_balance), 0);
    res.json({ method: 'cross-shard aggregation', shardsQueried: shardCount, customerCount, totalBalance });
  } catch (error) {
    res.status(503).json({ error: 'Agregasi gagal karena ada shard yang tidak tersedia.', detail: error.message });
  }
}
app.get('/summary/customers', customersSummaryHandler);
app.get('/customers/summary', customersSummaryHandler);

app.get('/customers/:id', async (req, res) => {
  try {
    const id = Number(req.params.id);
    const shard = shardIndexForCustomer(id);
    const result = await pools[shard].query(
      `SELECT c.id, c.name, c.email, c.city, a.balance
       FROM customers c LEFT JOIN accounts a ON a.customer_id = c.id WHERE c.id = $1`, [id]
    );
    if (!result.rowCount) return res.status(404).json({ error: 'Pelanggan tidak ditemukan.' });
    res.json({ shard: shard + 1, customer: result.rows[0] });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

app.get('/customers', async (_req, res) => {
  try {
    const parts = await Promise.all(pools.slice(0, shardCount).map((pool) => pool.query(
      `SELECT c.id, c.name, c.email, c.city, a.balance
       FROM customers c LEFT JOIN accounts a ON a.customer_id = c.id ORDER BY c.id`
    )));
    const customers = parts.flatMap((part) => part.rows).sort((a, b) => a.id - b.id);
    res.json({ method: 'scatter-gather', shardsQueried: shardCount, count: customers.length, customers });
  } catch (error) {
    res.status(503).json({ error: 'Scatter-gather tidak lengkap karena ada shard yang tidak tersedia.', detail: error.message });
  }
});

// CRUD pelanggan tetap ditempatkan di shard berdasarkan customer_id.
app.post('/customers', async (req, res) => {
  const { name, email, city } = req.body || {};
  if (typeof name !== 'string' || !name.trim() || typeof email !== 'string' || !email.trim() || typeof city !== 'string' || !city.trim()) {
    return res.status(400).json({ error: 'name, email, dan city wajib diisi.' });
  }
  try {
    const maxima = await Promise.all(pools.slice(0, shardCount).map((pool) =>
      pool.query('SELECT COALESCE(MAX(id), 0)::int AS max_id FROM customers')
    ));
    const newId = Math.max(0, ...maxima.map((item) => item.rows[0].max_id)) + 1;
    const shard = shardIndexForCustomer(newId);
    const customer = await runInTransaction(pools[shard], async (client) => {
      const result = await client.query(
        'INSERT INTO customers (id, name, email, city) VALUES ($1, $2, $3, $4) RETURNING id, name, email, city',
        [newId, name.trim(), email.trim(), city.trim()]
      );
      await client.query('INSERT INTO accounts (customer_id, balance) VALUES ($1, 0)', [newId]);
      return result.rows[0];
    });
    res.status(201).json({ message: 'Pelanggan berhasil ditambahkan.', shard: shard + 1, customer });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

app.put('/customers/:id', async (req, res) => {
  const id = Number(req.params.id);
  const { name, email, city } = req.body || {};
  if (!Number.isSafeInteger(id) || id < 1 || typeof name !== 'string' || !name.trim() || typeof email !== 'string' || !email.trim() || typeof city !== 'string' || !city.trim()) {
    return res.status(400).json({ error: 'ID, name, email, dan city harus valid.' });
  }
  try {
    const shard = shardIndexForCustomer(id);
    const result = await pools[shard].query(
      'UPDATE customers SET name = $1, email = $2, city = $3 WHERE id = $4 RETURNING id, name, email, city',
      [name.trim(), email.trim(), city.trim(), id]
    );
    if (!result.rowCount) return res.status(404).json({ error: 'Pelanggan tidak ditemukan.' });
    res.json({ message: 'Pelanggan berhasil diperbarui.', shard: shard + 1, customer: result.rows[0] });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

app.delete('/customers/:id', async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isSafeInteger(id) || id < 1) return res.status(400).json({ error: 'ID pelanggan tidak valid.' });
  try {
    const shard = shardIndexForCustomer(id);
    const deleted = await runInTransaction(pools[shard], async (client) => {
      await client.query('DELETE FROM orders WHERE customer_id = $1', [id]);
      return client.query('DELETE FROM customers WHERE id = $1 RETURNING id, name, email, city', [id]);
    });
    if (!deleted.rowCount) return res.status(404).json({ error: 'Pelanggan tidak ditemukan.' });
    res.json({ message: 'Pelanggan dan pesanan terkait berhasil dihapus.', shard: shard + 1, customer: deleted.rows[0] });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

app.get('/products/:id', async (req, res) => {
  try {
    const id = Number(req.params.id);
    if (!Number.isSafeInteger(id) || id < 1) return res.status(400).json({ error: 'ID produk tidak valid.' });
    const result = await pools[0].query('SELECT id, name, price, stock FROM products WHERE id = $1', [id]);
    if (!result.rowCount) return res.status(404).json({ error: 'Produk tidak ditemukan.' });
    res.json({ source: 'shard1 (replicated catalog)', product: result.rows[0] });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

app.get('/products', async (_req, res) => {
  try {
    const result = await pools[0].query('SELECT id, name, price, stock FROM products ORDER BY id');
    res.json({ source: 'shard1 (replicated catalog)', count: result.rowCount, products: result.rows });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

// CREATE produk menggunakan Saga: jika insert gagal di salah satu replika,
// produk di replika yang sudah berhasil dihapus kembali (kompensasi).
app.post('/products', async (req, res) => {
  const { id, name, price, stock } = req.body || {};
  const validationError = validateProductInput({ id, name, price, stock });
  if (validationError) return res.status(400).json({ error: validationError });
  const productId = Number(id);
  const afterData = { id: productId, name: name.trim(), price: Number(price), stock: Number(stock) };

  try {
    const snapshots = await readProductSnapshots(productId);
    const existing = snapshots.filter((item) => item.product);
    if (existing.length) {
      return res.status(409).json({
        error: 'ID produk sudah digunakan pada sebagian atau seluruh replika.',
        existingShards: existing.map((item) => item.shard)
      });
    }
    const result = await runProductSaga({
      operation: 'CREATE', productId, beforeData: null, afterData,
      apply: (index) => pools[index].query(
        'INSERT INTO products (id, name, price, stock) VALUES ($1, $2, $3, $4)',
        [afterData.id, afterData.name, afterData.price, afterData.stock]
      ),
      compensate: (index) => pools[index].query('DELETE FROM products WHERE id = $1', [productId])
    });
    if (!result.ok) return res.status(result.httpStatus).json(result);
    res.status(201).json({ ...result, message: 'Produk berhasil ditambahkan pada seluruh replika.' });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

// UPDATE produk menyimpan snapshot tiap replika sebelum perubahan. Jika satu
// shard gagal, snapshot pada shard yang sudah diubah dipulihkan.
app.put('/products/:id', async (req, res) => {
  const productId = Number(req.params.id);
  const { name, price, stock } = req.body || {};
  const validationError = validateProductInput({ id: productId, name, price, stock });
  if (validationError) return res.status(400).json({ error: validationError });
  const afterData = { id: productId, name: name.trim(), price: Number(price), stock: Number(stock) };

  try {
    const snapshots = await readProductSnapshots(productId);
    const existing = snapshots.filter((item) => item.product);
    if (!existing.length) return res.status(404).json({ error: 'Produk tidak ditemukan pada replika mana pun.' });
    if (existing.length !== pools.length) {
      return res.status(409).json({ error: 'Katalog sudah tidak konsisten sebelum update.', existingShards: existing.map((item) => item.shard) });
    }
    const beforeData = snapshots.map((item) => ({ shard: item.shard, ...item.product }));
    const result = await runProductSaga({
      operation: 'UPDATE', productId, beforeData, afterData,
      apply: (index) => pools[index].query(
        'UPDATE products SET name = $1, price = $2, stock = $3, updated_at = NOW() WHERE id = $4',
        [afterData.name, afterData.price, afterData.stock, productId]
      ),
      compensate: (index) => {
        const old = snapshots[index].product;
        return pools[index].query(
          'UPDATE products SET name = $1, price = $2, stock = $3, updated_at = NOW() WHERE id = $4',
          [old.name, old.price, old.stock, productId]
        );
      }
    });
    if (!result.ok) return res.status(result.httpStatus).json(result);
    res.json({ ...result, message: 'Produk berhasil diperbarui pada seluruh replika.' });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

// DELETE produk menyimpan data lama agar dapat di-insert kembali sebagai aksi
// kompensasi jika penghapusan gagal pada salah satu replika.
app.delete('/products/:id', async (req, res) => {
  const productId = Number(req.params.id);
  if (!Number.isSafeInteger(productId) || productId < 1) return res.status(400).json({ error: 'ID produk tidak valid.' });

  try {
    const snapshots = await readProductSnapshots(productId);
    const existing = snapshots.filter((item) => item.product);
    if (!existing.length) return res.status(404).json({ error: 'Produk tidak ditemukan pada replika mana pun.' });
    if (existing.length !== pools.length) {
      return res.status(409).json({ error: 'Katalog sudah tidak konsisten sebelum delete.', existingShards: existing.map((item) => item.shard) });
    }
    const beforeData = snapshots.map((item) => ({ shard: item.shard, ...item.product }));
    const result = await runProductSaga({
      operation: 'DELETE', productId, beforeData, afterData: null,
      apply: (index) => pools[index].query('DELETE FROM products WHERE id = $1', [productId]),
      compensate: (index) => {
        const old = snapshots[index].product;
        return pools[index].query(
          'INSERT INTO products (id, name, price, stock) VALUES ($1, $2, $3, $4)',
          [old.id, old.name, old.price, old.stock]
        );
      }
    });
    if (!result.ok) return res.status(result.httpStatus).json(result);
    res.json({ ...result, message: 'Produk berhasil dihapus dari seluruh replika.' });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

app.get('/saga-log', async (_req, res) => {
  try {
    const result = await pools[0].query(
      `SELECT id, operation, product_id, status, completed_shards,
              compensated_shards, detail, created_at, updated_at
       FROM product_saga_log ORDER BY created_at DESC LIMIT 30`
    );
    res.json({ logs: result.rows });
  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

let server;
async function startServer() {
  await ensureProductSagaTable();
  server = app.listen(PORT, () => {
    console.log(`Distributed Shop berjalan di http://localhost:${PORT} | SHARD_COUNT=${shardCount}`);
  });
}

async function shutdown() {
  if (!server) {
    await closePools();
    process.exit(0);
    return;
  }
  server.close(async () => {
    await closePools();
    process.exit(0);
  });
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

startServer().catch(async (error) => {
  console.error('Gagal menyiapkan server:', error.message);
  try { await closePools(); } catch (_) { /* abaikan saat proses keluar */ }
  process.exit(1);
});
