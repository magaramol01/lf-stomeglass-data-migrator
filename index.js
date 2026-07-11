/**
 * LF StormGlass Migration / Backfill Script  (STANDALONE)
 * -------------------------------------------------------
 * Self-contained. Does NOT import anything from the project's src/ — it only
 * uses installed npm packages (amqplib, axios, redis, dateformat) and env vars.
 * The LF StormGlass report business logic is inlined below so this script
 * behaves exactly like the live `LF_StromGlass` consumer, except it pulls
 * records from the database instead of consuming from RabbitMQ.
 *
 * Flow per record:
 *   DB record -> StormGlass API -> match packet hour -> build weather payload
 *             -> publish to TUNNED_WEATHER_DATA_AG_SERVICE_QUEUE (RabbitMQ)
 *             -> set Redis key `${tenantId}_${vesselId}_HF_SG`
 *
 * Run:
 *   node --env-file=.env lfStormglassMigration.js
 *
 * NOTE: The database / inbound layer (fetchRecordsFromDatabase) lives in db.js.
 *       See the record-shape reference block below for what it returns.
 */

import amqp from 'amqplib';
import axios from 'axios';
import { createClient } from 'redis';
import dateFormat from 'dateformat';
import { fetchRecordsFromDatabase } from './db.js';

// ---------------------------------------------------------------------------
// Config (read straight from environment — no project constants)
// ---------------------------------------------------------------------------
const RABBITMQ_CONNECTION_STRING =
    process.env.ENV === 'LOCAL'
        ? process.env.RABBITMQ_CONNECTION_STRING_LOCAL
        : process.env.RABBITMQ_CONNECTION_STRING;
const REDIS_CONNECTION_STRING =
    process.env.REDIS_CONNECTION_STRING || 'redis://sshuser:adminssh@localhost:9326';
const SG_API_KEY = process.env.SG_API_KEY || 'NULL';
const SG_API_URI = process.env.SG_API_URI || 'NULL';

const TUNNED_WEATHER_DATA_AG_SERVICE_QUEUE = 'TUNNED_WEATHER_DATA_AG_SERVICE_QUEUE';

// Hardcoded journey counter for the migration. Change here if needed.
let journeyCount = 1;

const COMMON_DATE_FORMAT = 'yyyy-mm-dd HH:MM:ss';

// ---------------------------------------------------------------------------
// INBOUND / DATABASE LAYER  ——  implemented in db.js
// ---------------------------------------------------------------------------
// fetchRecordsFromDatabase() (imported above) returns an array of records in
// the shape below — the same fields the live LF consumer receives:
//
//   {
//     vesselId:          number,
//     tenantId:          string,          // tenant / database name
//     vesselMappingName: string,
//     payload: {
//       LatitudeHF:          number|string, // REQUIRED
//       Latitude_Direction:  string,        // 'N' | 'S'
//       LongitudeHF:         number|string, // REQUIRED
//       Longitude_Direction: string,        // 'E' | 'W'
//       AIS_SPEED:           number,
//       Vessel_Heading:      number,
//       AIS_COURSE:          number,
//       VoyageNumber:        string,        // REQUIRED
//       Timestamp:           Date|string,   // REQUIRED — packet time
//     }
//   }

// ---------------------------------------------------------------------------
// Business logic (inlined from the LF StormGlass report)
// ---------------------------------------------------------------------------

/** StormGlass weather API fetch (mirrors src/controller/stormGlass.controller.ts). */
async function fetchWeatherData(lat, lng, packetTime) {
    const params = [
        'waveDirection',
        'waveHeight',
        'swellDirection',
        'swellHeight',
        'windSpeed',
        'windDirection',
        'currentSpeed',
        'currentDirection',
        'swellPeriod',
        'windWaveHeight',
        'windWavePeriod',
    ].join(',');

    const endDateInMillis = new Date(packetTime).setDate(new Date(packetTime).getDate() + 1);
    const startUTC = dateFormat(packetTime, 'yyyy-m-dd');
    const endUTC = dateFormat(new Date(endDateInMillis), 'yyyy-m-dd');

    const url = `${SG_API_URI}/weather/point?lat=${lat}&lng=${lng}&params=${params}&start=${startUTC}&end=${endUTC}`;
    console.info(`[LF-MIGRATION] Fetching StormGlass data :: ${url}`);
    try {
        const response = await axios.get(url, { headers: { Authorization: SG_API_KEY } });
        return response.data;
    } catch (error) {
        console.error(`[LF-MIGRATION] StormGlass fetch failed: ${error}`);
        return null;
    }
}

/** Pick the StormGlass hour matching the packet timestamp. */
function findMatchingWeatherData(weatherDataHrs, timestamp) {
    const formattedTimestamp = dateFormat(timestamp, 'yyyy-mm-dd H', true);
    return (
        weatherDataHrs.find(
            (timePacket) =>
                dateFormat(timePacket.time.split('+')[0], 'yyyy-mm-dd H') === formattedTimestamp,
        ) || null
    );
}

/** Build the weather payload object (mirrors prepareLFWeatherData). */
function prepareLFWeatherData(weatherData, payload, vesselId, journeyCounter, timestamp) {
    const { AIS_SPEED, Vessel_Heading, AIS_COURSE, Latitude_Direction, Longitude_Direction, VoyageNumber } =
        payload;

    return {
        lat: payload.LatitudeHF,
        long: payload.LongitudeHF,
        weatherData: JSON.stringify(weatherData),
        nmeaData: JSON.stringify({
            sog: AIS_SPEED,
            vesselHeading: Vessel_Heading,
            currentVesselCourse: AIS_COURSE,
            latDirection: Latitude_Direction,
            longDirection: Longitude_Direction,
        }),
        vesselId,
        createdTs: dateFormat(getNewDate(), COMMON_DATE_FORMAT),
        packetTs: dateFormat(timestamp, COMMON_DATE_FORMAT),
        journeyCounter,
        voyage: VoyageNumber,
        type: 'LF',
    };
}

/** Beaufort scale number from wind speed (m/s). */
function getBeaufortNumber(windSpeed) {
    if (windSpeed < 0.5) return 0;
    else if (windSpeed < 1.5) return 1;
    else if (windSpeed < 3.3) return 2;
    else if (windSpeed < 5.5) return 3;
    else if (windSpeed < 8.0) return 4;
    else if (windSpeed < 10.8) return 5;
    else if (windSpeed < 13.9) return 6;
    else if (windSpeed < 17.2) return 7;
    else if (windSpeed < 20.8) return 8;
    else if (windSpeed < 24.5) return 9;
    else if (windSpeed < 28.5) return 10;
    else if (windSpeed < 32.7) return 11;
    else return 12;
}

/** UTC "now" as a Date (mirrors helper.getNewDate). */
function getNewDate() {
    return new Date(new Date().toLocaleString('en-US', { timeZone: 'Etc/UTC' }));
}

/** Map StormGlass keys to the standardized Redis packet (mirrors stormGlassKeyMapper). */
function stormGlassKeyMapper(vesselId, weatherData, formattedPacketTime) {
    const dataKeys = [
        { key: 'waveDirection', target: 'stormGlassWaveDirection' },
        { key: 'waveHeight', target: 'stormGlassWaveHeight' },
        { key: 'swellDirection', target: 'stormGlassSwellDirection' },
        { key: 'swellHeight', target: 'stormGlassSwellHeight' },
        { key: 'windSpeed', target: 'stormGlassWindSpeed' },
        { key: 'windDirection', target: 'stormGlassWindDirection' },
        { key: 'currentSpeed', target: 'stormGlassCurrentSpeed' },
        { key: 'currentDirection', target: 'stormGlassCurrentDirection' },
        { key: 'swellPeriod', target: 'stormGlassSwellPeriod' },
        { key: 'windWaveHeight', target: 'stormGlassWindWaveHeight' },
        { key: 'windWavePeriod', target: 'stormGlassWindWavePeriod' },
    ];

    const stormGlassWindBft = getBeaufortNumber(weatherData.windSpeed?.sg || '');

    const packetData = {
        Timestamp: formattedPacketTime,
        stormGlassWindBft: stormGlassWindBft || '',
    };

    dataKeys.forEach(({ key, target }) => {
        packetData[target] = weatherData[key]?.sg || '';
    });

    return packetData;
}

/** Outbound envelope for RabbitMQ (mirrors toRabbitMqServiceFormat). */
function toRabbitMqServiceFormat(message, vesselId, tenantId, vesselName) {
    return {
        packet: message,
        otherData: { vesselMappingName: vesselName, tenantId, vesselId },
    };
}

/** Outbound key/value for Redis (mirrors toRedisServiceFormat). */
function toRedisServiceFormat(message, vesselId, tenantId /*, vesselName */) {
    return { key: `${tenantId}_${vesselId}_HF`, message };
}

/**
 * Generate weather data for one LF record and send it to RabbitMQ + Redis.
 * (mirrors generateWeatherDataFromLF, with journeyCounter passed in.)
 */
async function generateWeatherDataFromLF(channel, redis, payload, vesselId, tenantId, vesselMappingName, journeyCounter) {
    console.info(`[LF-MIGRATION] Generating weather data for vesselId: ${vesselId}, tenantId: ${tenantId}`);

    if (!payload.LatitudeHF || !payload.LongitudeHF || !payload.Timestamp || !payload.VoyageNumber) {
        console.warn(
            `[LF-MIGRATION] Not enough payload for vesselId: ${vesselId}, tenantId: ${tenantId}`,
            {
                LatitudeHF: payload.LatitudeHF,
                LongitudeHF: payload.LongitudeHF,
                Timestamp: payload.Timestamp,
                VoyageNumber: payload.VoyageNumber,
            },
        );
        return;
    }

    const stormGlassWeatherDataResponse = await fetchWeatherData(
        payload.LatitudeHF,
        payload.LongitudeHF,
        payload.Timestamp,
    );

    if (!stormGlassWeatherDataResponse) return;

    const currentPacketTimeWeatherData = findMatchingWeatherData(
        stormGlassWeatherDataResponse.hours,
        payload.Timestamp,
    );
    if (!currentPacketTimeWeatherData) return;

    const currentLocationWeatherData = prepareLFWeatherData(
        currentPacketTimeWeatherData,
        payload,
        vesselId,
        journeyCounter,
        payload.Timestamp,
    );

    const mappedSgData = stormGlassKeyMapper(vesselId, currentPacketTimeWeatherData, payload.Timestamp);

    // -> RabbitMQ (TUNNED_WEATHER_DATA_AG_SERVICE_QUEUE)
    const rmqMessage = toRabbitMqServiceFormat(
        currentLocationWeatherData,
        vesselId,
        tenantId,
        vesselMappingName,
    );
    channel.sendToQueue(TUNNED_WEATHER_DATA_AG_SERVICE_QUEUE, Buffer.from(JSON.stringify(rmqMessage)));

    // -> Redis (`${tenantId}_${vesselId}_HF_SG`)
    const { key, message } = toRedisServiceFormat(mappedSgData, vesselId, tenantId, vesselMappingName);
    await redis.set(`${key}_SG`, JSON.stringify(message));

    console.info(`[LF-MIGRATION] Weather data sent to RabbitMQ and Redis for vesselId: ${vesselId}, tenantId: ${tenantId}`);
}

// ---------------------------------------------------------------------------
// Orchestration
// ---------------------------------------------------------------------------
async function main() {
    // 1) Connect infrastructure directly (amqplib + redis).
    console.info('[LF-MIGRATION] Connecting to RabbitMQ...');
    const connection = await amqp.connect(String(RABBITMQ_CONNECTION_STRING));
    const channel = await connection.createChannel();
    await channel.assertQueue(TUNNED_WEATHER_DATA_AG_SERVICE_QUEUE, { durable: true });

    console.info('[LF-MIGRATION] Connecting to Redis...');
    const redis = createClient({ url: String(REDIS_CONNECTION_STRING) });
    redis.on('error', (err) => console.error(`[LF-MIGRATION] Redis error: ${err}`));
    await redis.connect();

    // 2) Inbound: pull the historical LF records from the database.
    const records = await fetchRecordsFromDatabase();
    console.info(`[LF-MIGRATION] Fetched ${records.length} LF record(s) to process.`);

    // 3) Process each record with the inlined report logic.
    let processed = 0;
    let failed = 0;
    for (let i = 0; i < records.length; i++) {
        const { payload, vesselId, tenantId, vesselMappingName } = records[i];
        try {
            await generateWeatherDataFromLF(
                channel,
                redis,
                payload,
                vesselId,
                tenantId,
                vesselMappingName,
                journeyCount,
            );
            processed++;
        } catch (error) {
            failed++;
            console.error(
                `[LF-MIGRATION] Failed record ${i} (vesselId=${vesselId}, tenantId=${tenantId}, ts=${payload?.Timestamp}): ${error}`,
            );
        }
    }

    console.info(`[LF-MIGRATION] Done. total=${records.length}, processed=${processed}, failed=${failed}`);

    // 4) Teardown.
    await redis.quit();
    await channel.close();
    await connection.close();
    process.exit(0);
}

main().catch((error) => {
    console.error(`[LF-MIGRATION] Fatal error: ${error}`);
    process.exit(1);
});
