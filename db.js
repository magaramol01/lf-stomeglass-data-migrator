/**
 * LF StormGlass Migration — Inbound / Database Layer  (STANDALONE)
 * ----------------------------------------------------------------
 * Self-contained. Uses only the installed `pg` package and env vars — it does
 * NOT import anything from the project's src/.
 *
 * `fetchRecordsFromDatabase()` reads the historical LF packets straight from
 * PostgreSQL and returns them in the exact shape the live LF consumer receives
 * (see index.js). Records are pulled from `<schema>.highfrequencydata` (the
 * jsonb `packetdata` column holds the full NMEA payload, incl. VoyageNumber)
 * and joined to `<schema>.ship` for the vessel mapping name. One record is
 * emitted per DB row, across every tenant database listed in DB_TENANTS.
 *
 * Required env:
 *   DB_HOST, DB_USER, DB_PASSWORD, DB_PORT
 *   DB_TENANTS   — JSON array of tenant database names, e.g. ["shipping_db"]
 *   START_DATE   — ISO 8601, inclusive lower bound on packettime
 *   END_DATE     — ISO 8601, inclusive upper bound on packettime
 *
 * Optional env:
 *   DB_SCHEMA                — schema holding the tables (default 'shipping_db')
 *   VESSEL_IDS               — JSON array of vessel ids to restrict to, e.g. [1,2]
 *   DB_POOL_MAX              — max pool connections per tenant (default 10)
 *   DB_IDLE_TIMEOUT_MS       — idle client timeout (default 30000)
 *   DB_CONNECTION_TIMEOUT_MS — connection acquisition timeout (default 10000)
 *   DB_STATEMENT_TIMEOUT_MS  — per-statement timeout, 0 = unlimited (default 0)
 */

import pg from 'pg';

const { Pool } = pg;

// ---------------------------------------------------------------------------
// Env parsing helpers
// ---------------------------------------------------------------------------
const DB_SCHEMA = process.env.DB_SCHEMA || 'shipping_db';

function requireEnv(name) {
    const value = process.env[name];
    if (value == null || value === '') {
        throw new Error(`[LF-MIGRATION] Missing required environment variable: ${name}`);
    }
    return value;
}

/** Parse a JSON-array env var, tolerating a bare comma-separated fallback. */
function parseArrayEnv(raw) {
    if (!raw || raw.trim() === '' || raw.trim() === '[]') return [];
    try {
        const parsed = JSON.parse(raw);
        if (Array.isArray(parsed)) return parsed;
    } catch {
        // fall through to the comma-separated fallback
    }
    return raw
        .replace(/^\[|\]$/g, '')
        .split(',')
        .map((s) => s.trim().replace(/^["']|["']$/g, ''))
        .filter((s) => s !== '');
}

function parseTenants() {
    const tenants = parseArrayEnv(requireEnv('DB_TENANTS')).map(String);
    if (tenants.length === 0) {
        throw new Error('[LF-MIGRATION] DB_TENANTS must contain at least one database name.');
    }
    return tenants;
}

function parseVesselIds() {
    return parseArrayEnv(process.env.VESSEL_IDS).map((id) => {
        const num = Number(String(id).trim());
        if (!Number.isInteger(num)) {
            throw new Error(`[LF-MIGRATION] Invalid vessel id "${id}" in VESSEL_IDS`);
        }
        return num;
    });
}

function toInt(raw, fallback) {
    const value = raw == null || raw === '' ? fallback : parseInt(raw, 10);
    return Number.isNaN(value) ? fallback : value;
}

// ---------------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------------
/** Build a pg Pool for a single tenant database and verify connectivity. */
async function createTenantPool(tenantDb) {
    const statementTimeout = toInt(process.env.DB_STATEMENT_TIMEOUT_MS, 0);
    const pool = new Pool({
        host: requireEnv('DB_HOST'),
        user: requireEnv('DB_USER'),
        password: requireEnv('DB_PASSWORD'),
        port: toInt(process.env.DB_PORT, 5432),
        database: tenantDb,
        max: toInt(process.env.DB_POOL_MAX, 10),
        idleTimeoutMillis: toInt(process.env.DB_IDLE_TIMEOUT_MS, 30000),
        connectionTimeoutMillis: toInt(process.env.DB_CONNECTION_TIMEOUT_MS, 10000),
        // 0 = unlimited; only set a bound when configured.
        ...(statementTimeout > 0 ? { statement_timeout: statementTimeout } : {}),
    });

    pool.on('error', (err) =>
        console.error(`[LF-MIGRATION] Idle client error (tenant=${tenantDb}): ${err.message}`),
    );

    try {
        await pool.query('SELECT 1');
    } catch (error) {
        await pool.end().catch(() => {});
        throw new Error(`[LF-MIGRATION] Failed to connect to tenant "${tenantDb}": ${error.message}`);
    }

    return pool;
}

// ---------------------------------------------------------------------------
// Query
// ---------------------------------------------------------------------------
/**
 * Fetch LF packets for one tenant, mapped into the record shape index.js expects.
 * `packetdata` is rebuilt with jsonb_build_object so only the fields the LF
 * report uses are returned (and their JSON types are preserved by the pg driver).
 */
async function fetchTenantRecords(pool, tenantDb, startDate, endDate, vesselIds) {
    const params = [startDate, endDate];
    let vesselFilter = '';
    if (vesselIds.length > 0) {
        params.push(vesselIds);
        vesselFilter = `AND h.vesselid = ANY($${params.length})`;
    }

    const query = `
        SELECT
            h.vesselid                       AS "vesselId",
            s.mappingname                    AS "vesselMappingName",
            jsonb_build_object(
                'LatitudeHF',          h.packetdata->'LatitudeHF',
                'Latitude_Direction',  h.packetdata->'Latitude_Direction',
                'LongitudeHF',         h.packetdata->'LongitudeHF',
                'Longitude_Direction', h.packetdata->'Longitude_Direction',
                'AIS_SPEED',           h.packetdata->'AIS_SPEED',
                'Vessel_Heading',      h.packetdata->'Vessel_Heading',
                'AIS_COURSE',          h.packetdata->'AIS_COURSE',
                'VoyageNumber',        h.packetdata->'VoyageNumber',
                'Timestamp',           h.packetdata->'Timestamp'
            )                                AS payload
        FROM "${DB_SCHEMA}".highfrequencydata h
        JOIN "${DB_SCHEMA}".ship s ON s.id = h.vesselid
        WHERE h.packettime >= $1 AND h.packettime <= $2
          ${vesselFilter}
        ORDER BY h.vesselid, h.packettime ASC;
    `;

    const { rows } = await pool.query(query, params);

    return rows.map((row) => ({
        vesselId: row.vesselId,
        tenantId: tenantDb,
        vesselMappingName: row.vesselMappingName,
        payload: row.payload,
    }));
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------
/**
 * Read the historical LF records from every configured tenant database and
 * return a single flat array shaped as documented in index.js.
 */
export async function fetchRecordsFromDatabase() {
    const tenants = parseTenants();
    const vesselIds = parseVesselIds();
    const startDate = requireEnv('START_DATE');
    const endDate = requireEnv('END_DATE');

    console.info(
        `[LF-MIGRATION] Reading LF records from ${tenants.length} tenant(s) ` +
            `[${tenants.join(', ')}] between ${startDate} and ${endDate}` +
            (vesselIds.length ? ` for vessels [${vesselIds.join(', ')}]` : ''),
    );

    const records = [];
    for (const tenantDb of tenants) {
        let pool;
        try {
            pool = await createTenantPool(tenantDb);
            const tenantRecords = await fetchTenantRecords(pool, tenantDb, startDate, endDate, vesselIds);
            console.info(`[LF-MIGRATION] Tenant "${tenantDb}": fetched ${tenantRecords.length} record(s).`);
            // Append one-by-one — spreading a large array into push() can blow the call stack.
            for (const record of tenantRecords) records.push(record);
        } finally {
            if (pool) await pool.end().catch(() => {});
        }
    }

    return records;
}
