// DbWriter: writes the results of the IngestEngine to TimescaleDB.
// Connection details and credentials come from the PG* environment variables
// (PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE); the pg library reads these itself.
//
// Write rules:
// - entities are registered at startup on ha_entity_id (existing rows are
//   updated in place, only new rows are inserted, so the entity_id_seq
//   sequence is not consumed for already-registered entities);
// - measurement and energy_delta are written idempotently
//   (ON CONFLICT DO NOTHING: an already written bucket remains unchanged);
// - price is upserted: a newer price for the same hour wins;
// - gas_price is upserted on day: the engine already applies the
//   "first observation of the day wins" rule, the upsert only makes
//   restarts idempotent (the same value is written again).
// Note: for gas entities the energy_delta column delta_kwh holds cubic
// metres (m3); the unit in the entity table determines the interpretation.
//
// Backfill support (additive, see docs/backfill-design.md): writeEnergyDelta
// takes an optional source (default 'ingest', so the worker is unchanged)
// and every write method returns a promise that resolves to the number of
// rows actually inserted (0 on conflict or error). The backfill mechanism
// uses this to label repaired rows 'backfill-ha-history' and to count what
// a repair run really wrote; the worker ignores the return values.

import pg from "pg";

export class DbWriter {
  /** @param {Array} entities - the entities from the configuration */
  constructor(entities) {
    this.pool = new pg.Pool();
    /** @type {Map<string, number>} haEntityId -> entity.id */
    this.ids = new Map();
    this.entities = entities;
  }

  async init() {
    const entities = this.entities.filter(
      (e) => e.kind !== "price" && e.kind !== "gas_price" // prices are not stored in the entity table
    );
    if (entities.length === 0) return;
    // Pre-select the entities that already exist. INSERT ... ON CONFLICT
    // evaluates nextval('entity_id_seq') for every row it attempts, even when
    // the conflict path is taken, so upserting an already-registered entity
    // would still burn one SMALLSERIAL value (max 32767) per entity per run
    // and eventually fail with "reached maximum value of sequence". Only
    // genuinely new entities may reach the INSERT below.
    const existing = await this.pool.query(
      `SELECT id, ha_entity_id FROM entity WHERE ha_entity_id = ANY($1)`,
      [entities.map((e) => e.haEntityId)]
    );
    const idByHaId = new Map(existing.rows.map((r) => [r.ha_entity_id, r.id]));
    const missing = [];
    for (const e of entities) {
      const fields = [e.name ?? e.haEntityId, e.domain ?? "other", e.unit ?? null, e.kind === "counter"];
      if (idByHaId.has(e.haEntityId)) {
        // Already registered: refresh the mutable fields in place; this
        // UPDATE consumes no sequence value.
        await this.pool.query(
          `UPDATE entity
           SET name = $2,
               domain = $3,
               unit = $4,
               is_counter = $5
           WHERE ha_entity_id = $1`,
          [e.haEntityId, ...fields]
        );
      } else {
        missing.push([e, fields]);
      }
    }
    for (const [e, fields] of missing) {
      const res = await this.pool.query(
        `INSERT INTO entity (ha_entity_id, name, domain, unit, is_counter)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (ha_entity_id) DO UPDATE
           SET name = EXCLUDED.name,
               domain = EXCLUDED.domain,
               unit = EXCLUDED.unit,
               is_counter = EXCLUDED.is_counter
         RETURNING id`,
        [e.haEntityId, ...fields]
      );
      idByHaId.set(e.haEntityId, res.rows[0].id);
    }
    for (const e of entities) this.ids.set(e.haEntityId, idByHaId.get(e.haEntityId));
  }

  writeMeasurement(meta, tsMs, value) {
    const id = this.ids.get(meta.haEntityId);
    if (id === undefined) return Promise.resolve(0);
    return this.pool
      .query(
        `INSERT INTO measurement (entity_id, ts, value)
         VALUES ($1, $2, $3)
         ON CONFLICT DO NOTHING`,
        [id, iso(tsMs), value]
      )
      .then((res) => res.rowCount ?? 0)
      .catch((e) => {
        console.error("measurement write error:", e.message);
        return 0;
      });
  }

  writeEnergyDelta(meta, tsMs, deltaKwh, source = "ingest") {
    const id = this.ids.get(meta.haEntityId);
    if (id === undefined) return Promise.resolve(0);
    return this.pool
      .query(
        `INSERT INTO energy_delta (entity_id, ts, delta_kwh, source)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT DO NOTHING`,
        [id, iso(tsMs), deltaKwh, source]
      )
      .then((res) => res.rowCount ?? 0)
      .catch((e) => {
        console.error("energy_delta write error:", e.message);
        return 0;
      });
  }

  writePrice(meta, tsMs, priceEur) {
    return this.pool
      .query(
        `INSERT INTO price (ts, tariff, price_eur, source)
         VALUES ($1, 'normaal', $2, $3)
         ON CONFLICT (ts, tariff) DO UPDATE
           SET price_eur = EXCLUDED.price_eur`,
        [iso(tsMs), priceEur, meta.source ?? "zonneplan"]
      )
      .then((res) => res.rowCount ?? 0)
      .catch((e) => {
        console.error("price write error:", e.message);
        return 0;
      });
  }

  writeGasPrice(meta, day, priceEur) {
    return this.pool
      .query(
        `INSERT INTO gas_price (day, price_eur_per_m3, source)
         VALUES ($1, $2, $3)
         ON CONFLICT (day) DO UPDATE
           SET price_eur_per_m3 = EXCLUDED.price_eur_per_m3,
               source = EXCLUDED.source`,
        [day, priceEur, meta.source ?? "zonneplan"]
      )
      .then((res) => res.rowCount ?? 0)
      .catch((e) => {
        console.error("gas_price write error:", e.message);
        return 0;
      });
  }

  async close() {
    await this.pool.end();
  }
}

function iso(tsMs) {
  return new Date(tsMs).toISOString();
}
