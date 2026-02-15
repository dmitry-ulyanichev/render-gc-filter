// services/gc_filter_worker/workers/filter-service.js - Queue-based filter service (Docker)
const SteamUser = require('steam-user');
const SteamTotp = require('steam-totp');
const GlobalOffensive = require('globaloffensive');
const SteamID = require('steamid');
const fs = require('fs');
const path = require('path');
const https = require('https');
const http = require('http');
const ConnectionManager = require('./connection-manager');

// Environment detection
const IS_RENDER = !!process.env.RENDER;
const LOG_DIR = path.join(__dirname, '../logs');

// Validate required env vars and build config
function loadConfigFromEnv() {
    const required = {
        STEAM_USERNAME: process.env.STEAM_USERNAME,
        STEAM_PASSWORD: process.env.STEAM_PASSWORD,
        STEAM_SHARED_SECRET: process.env.STEAM_SHARED_SECRET,
        QUEUE_API_URL: process.env.NODE_API_SERVICE_URL,
        API_KEY: process.env.LINK_HARVESTER_API_KEY,
        DJANGO_API_URL: process.env.MARK_PROCESSED_API_URL,
        INSTANCE_ID: process.env.GC_FILTER_WORKER_INSTANCE_ID
    };

    const missing = Object.entries(required)
        .filter(([, value]) => !value)
        .map(([key]) => key);

    if (missing.length > 0) {
        throw new Error(`Missing required environment variables: ${missing.join(', ')}`);
    }

    // Processing delays from env (in seconds) or defaults
    const processingDelayMin = parseFloat(process.env.PROCESSING_DELAY_MIN) || 0.5;
    const processingDelayMax = parseFloat(process.env.PROCESSING_DELAY_MAX) || 1.0;

    return {
        steam_username: required.STEAM_USERNAME,
        steam_password: required.STEAM_PASSWORD,
        shared_secret: required.STEAM_SHARED_SECRET,

        QUEUE_API_URL: required.QUEUE_API_URL,
        API_KEY: required.API_KEY,
        DJANGO_API_URL: required.DJANGO_API_URL,

        LOG_DIR,

        CLAIM_BATCH_SIZE: 10,
        EMPTY_QUEUE_DELAY: 10000,

        PROCESSING_DELAY_MIN: processingDelayMin * 1000,
        PROCESSING_DELAY_MAX: processingDelayMax * 1000,
        LOGIN_TO_GAME_DELAY_MIN: 15000,
        LOGIN_TO_GAME_DELAY_MAX: 25000,

        ERROR_DELAY: 5000,
        MAX_RETRIES: 3,
        REQUEST_TIMEOUT: 20000,

        MAX_CONSECUTIVE_TIMEOUTS: 10,
        GC_CONNECTION_TIMEOUT: 120000,
    };
}

// Helper functions
function delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

function getRandomDelay(min, max) {
    return min + Math.random() * (max - min);
}

function logToFile(message, type = 'info') {
    const timestamp = new Date().toISOString();
    const logMessage = `[${timestamp}] [FILTER-QUEUE] ${message}\n`;

    console.log(logMessage.trim());

    if (!IS_RENDER) {
        try {
            if (type === 'error') {
                fs.appendFileSync(path.join(LOG_DIR, 'filter_error.log'), logMessage);
            } else {
                fs.appendFileSync(path.join(LOG_DIR, 'steam_id_filter.log'), logMessage);
            }
        } catch (err) {
            // Silently ignore file write errors
        }
    }
}

// Queue API helper functions
async function makeQueueApiRequest(method, endpoint, data = null, config) {
    return new Promise((resolve, reject) => {
        const url = new URL(endpoint, config.QUEUE_API_URL);
        const isHttps = url.protocol === 'https:';
        const httpModule = isHttps ? https : http;

        const options = {
            hostname: url.hostname,
            port: url.port || (isHttps ? 443 : 80),
            path: url.pathname,
            method: method,
            headers: {
                'Content-Type': 'application/json',
                'X-API-Key': config.API_KEY
            },
            timeout: 30000
        };

        if (data) {
            const postData = JSON.stringify(data);
            options.headers['Content-Length'] = Buffer.byteLength(postData);
        }

        const req = httpModule.request(options, (res) => {
            let responseData = '';

            res.on('data', (chunk) => {
                responseData += chunk;
            });

            res.on('end', () => {
                try {
                    const parsed = JSON.parse(responseData);
                    if (res.statusCode === 200 && parsed.success) {
                        resolve(parsed);
                    } else {
                        reject(new Error(`Queue API error: ${parsed.error || responseData}`));
                    }
                } catch (err) {
                    reject(new Error(`Failed to parse queue API response: ${err.message}`));
                }
            });
        });

        req.on('error', (err) => {
            reject(new Error(`Queue API request failed: ${err.message}`));
        });

        req.on('timeout', () => {
            req.destroy();
            reject(new Error('Queue API request timeout'));
        });

        if (data) {
            req.write(JSON.stringify(data));
        }

        req.end();
    });
}

// Django API helper functions
async function markSteamIdProcessed(steamID, config) {
    return new Promise((resolve, reject) => {
        const url = new URL(config.DJANGO_API_URL);
        const isHttps = url.protocol === 'https:';
        const httpModule = isHttps ? https : http;

        const postData = JSON.stringify({
            steam_id: steamID.toString()
        });

        const options = {
            hostname: url.hostname,
            port: url.port || (isHttps ? 443 : 80),
            path: url.pathname,
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'Content-Length': Buffer.byteLength(postData),
                'X-API-Key': config.API_KEY
            },
            timeout: 10000
        };

        const req = httpModule.request(options, (res) => {
            let data = '';

            res.on('data', (chunk) => {
                data += chunk;
            });

            res.on('end', () => {
                try {
                    if (res.statusCode === 200) {
                        const response = JSON.parse(data);
                        resolve(response);
                    } else {
                        reject(new Error(`API returned status ${res.statusCode}: ${data}`));
                    }
                } catch (err) {
                    reject(new Error(`Failed to parse API response: ${err.message}`));
                }
            });
        });

        req.on('error', (err) => {
            reject(new Error(`API request failed: ${err.message}`));
        });

        req.on('timeout', () => {
            req.destroy();
            reject(new Error('API request timeout'));
        });

        req.write(postData);
        req.end();
    });
}

async function markSteamIdProcessedWithRetries(steamID, config, maxRetries = 4) {
    let lastError;
    const backoffDelays = [2000, 4000, 8000, 16000];

    for (let attempt = 1; attempt <= maxRetries; attempt++) {
        try {
            const response = await markSteamIdProcessed(steamID, config);

            if (response.success) {
                if (response.created) {
                    logToFile(`Marked ${steamID} as processed in database`);
                } else {
                    logToFile(`${steamID} was already marked as processed`);
                }
                return true;
            } else {
                throw new Error(response.error || 'Unknown API error');
            }
        } catch (err) {
            lastError = err;
            logToFile(`Failed to mark ${steamID} as processed (attempt ${attempt}/${maxRetries}): ${err.message}`, 'error');

            if (attempt < maxRetries) {
                const delayMs = backoffDelays[attempt - 1];
                logToFile(`Waiting ${delayMs/1000}s before retry...`);
                await delay(delayMs);
            }
        }
    }

    logToFile(`Failed to mark ${steamID} as processed after ${maxRetries} attempts: ${lastError.message}`, 'error');
    return false;
}

// Main worker class
class FilterService {
    constructor() {
        this.config = loadConfigFromEnv();

        this.steamClient = new SteamUser();
        this.csgo = new GlobalOffensive(this.steamClient);
        this.running = false;
        this.processingActive = false;

        this.instanceId = this.config.INSTANCE_ID || process.env.GC_FILTER_WORKER_INSTANCE_ID;
        logToFile(`Instance ID: ${this.instanceId}`);
        logToFile(`Steam username: ${this.config.steam_username}`);
        logToFile(`Shared secret loaded: ${this.config.shared_secret ? 'yes (' + this.config.shared_secret.length + ' chars)' : 'NO'}`);

        // Current batch being processed
        this.currentBatch = [];
        this.currentItem = null;

        this.failureStats = {};

        // Enhanced connection management
        this.connectionManager = new ConnectionManager(this, this.config, this.instanceId);

        // Stats tracking
        this.requestCount = 0;
        this.consecutiveTimeouts = 0;
        this.lastSuccessTime = Date.now();
        this.sessionStartTime = Date.now();

        this.setupEventHandlers();
    }

    setupEventHandlers() {
        this.steamClient.on('loggedOn', () => {
            logToFile(`Logged into Steam as ${this.steamClient.steamID.getSteamID64()}`);
            this.steamClient.setPersona(SteamUser.EPersonaState.Online);

            const loginDelay = getRandomDelay(
                this.config.LOGIN_TO_GAME_DELAY_MIN,
                this.config.LOGIN_TO_GAME_DELAY_MAX
            );
            logToFile(`Waiting ${Math.round(loginDelay/1000)}s before launching CS:GO`);

            setTimeout(() => {
                if (this.running) {
                    logToFile('Launching CS:GO and connecting to GC');
                    this.steamClient.gamesPlayed([730]);
                    this.connectionManager.startConnectionTimer();
                }
            }, loginDelay);
        });

        this.steamClient.on('steamGuard', (domain, callback) => {
            logToFile(`Steam Guard code requested (domain: ${domain || 'none'})`);
            const code = SteamTotp.generateAuthCode(this.config.shared_secret);
            logToFile(`Generated TOTP code: ${code}`);
            callback(code);
        });

        this.csgo.on('connectedToGC', () => {
            logToFile('Connected to CS:GO Game Coordinator');
            this.connectionManager.clearConnectionTimer();
            this.connectionManager.reset();

            if (!this.processingActive) {
                this.startProcessing();
            }
        });

        this.csgo.on('disconnectedFromGC', (reason) => {
            logToFile(`Disconnected from GC: ${reason}`);
            this.processingActive = false;
        });

        this.steamClient.on('error', (err) => {
            logToFile(`Steam error: ${err.message}`, 'error');
            this.connectionManager.onSteamError(err);
        });

        this.steamClient.on('disconnected', (eresult, msg) => {
            logToFile(`Disconnected from Steam: ${msg}`, 'error');
            this.processingActive = false;

            if (this.running) {
                setTimeout(() => {
                    if (this.running) {
                        logToFile('Attempting to reconnect...');
                        this.login();
                    }
                }, 30000);
            }
        });
    }

    login() {
        try {
            const code = SteamTotp.generateAuthCode(this.config.shared_secret);
            logToFile(`Logging into Steam as ${this.config.steam_username}...`);
            logToFile(`Generated TOTP code: ${code}`);

            this.steamClient.logOn({
                accountName: this.config.steam_username,
                password: this.config.steam_password,
                twoFactorCode: code
            });
        } catch (error) {
            logToFile(`Failed to login: ${error.message}`, 'error');

            setTimeout(() => {
                if (this.running) {
                    this.login();
                }
            }, 5000);
        }
    }

    async start() {
        if (this.running) {
            logToFile('Filter service is already running');
            return;
        }

        this.running = true;
        this.sessionStartTime = Date.now();

        logToFile('Starting QUEUE-BASED Steam ID Filter Service Worker');
        logToFile(`Instance ID: ${this.instanceId}`);
        logToFile(`Processing: ${this.config.PROCESSING_DELAY_MIN/1000}-${this.config.PROCESSING_DELAY_MAX/1000}s delays`);
        logToFile(`Batch size: ${this.config.CLAIM_BATCH_SIZE} IDs per claim`);
        logToFile(`Queue API: ${this.config.QUEUE_API_URL}`);
        logToFile(`Django API: ${this.config.DJANGO_API_URL}`);

        // Clean up any orphaned claims from previous crash/restart
        await this.cleanupOrphanedClaims();

        // Log cooldown info if resuming after ban
        const cooldownInfo = this.connectionManager.getCooldownInfo();
        if (cooldownInfo.totalBans > 0) {
            logToFile(`Resuming from cooldown level ${cooldownInfo.cooldownLevel} after ${cooldownInfo.totalBans} previous bans`);
        }

        this.login();
    }

    async cleanupOrphanedClaims() {
        try {
            logToFile('Checking for orphaned claims from previous run...');
            const response = await makeQueueApiRequest('POST', 'queue/filter/release-instance', {
                instance_id: this.instanceId
            }, this.config);

            if (response.released_count > 0) {
                logToFile(`Released ${response.released_count} orphaned items from previous run`);
            } else {
                logToFile('No orphaned claims found');
            }
        } catch (error) {
            logToFile(`Warning: Could not clean up orphaned claims: ${error.message}`, 'error');
            logToFile('Continuing startup anyway...', 'error');
        }
    }

    startProcessing() {
        if (this.processingActive) return;
        this.processingActive = true;
        logToFile('Starting queue processing - aggressive mode!');
        this.processQueue();
    }

    async processQueue() {
        while (this.running && this.processingActive) {
            try {
                if (this.currentBatch.length === 0) {
                    const batch = await this.claimBatchFromQueue();
                    if (!batch || batch.length === 0) {
                        await delay(this.config.EMPTY_QUEUE_DELAY);
                        continue;
                    }
                    this.currentBatch = batch;
                    logToFile(`Claimed batch of ${batch.length} IDs from queue`);
                }

                const item = this.currentBatch.shift();
                this.currentItem = item;

                logToFile(`Processing ${item.id} (${item.username}) - ${this.currentBatch.length} remaining in batch`);

                const processResult = await this.processSteamIDWithRetries(item.id, this.config.MAX_RETRIES);

                if (processResult.success) {
                    if (processResult.markingSucceeded === false) {
                        await this.releaseToFilterQueue([item.id]);
                        logToFile(`${item.id} released back to queue - profile check succeeded but marking failed after exponential backoff`);

                        if (!this.failureStats[item.id]) {
                            this.failureStats[item.id] = 0;
                        }
                        this.failureStats[item.id]++;
                    } else if (processResult.passed) {
                        await this.addToValidatorQueue(item.id, item.username);
                        await this.completeInFilterQueue([item.id]);
                        logToFile(`${item.id} passed filters and added to validator queue`);

                        this.requestCount++;
                        this.lastSuccessTime = Date.now();
                        this.consecutiveTimeouts = 0;
                    } else {
                        await this.completeInFilterQueue([item.id]);
                        logToFile(`${item.id} filtered out: ${processResult.filterReason || 'does not meet criteria'}`);

                        this.requestCount++;
                        this.consecutiveTimeouts = 0;
                    }
                } else {
                    await this.releaseToFilterQueue([item.id]);
                    logToFile(`${item.id} released back to queue due to error: ${processResult.error?.message || 'unknown error'}`);

                    if (!this.failureStats[item.id]) {
                        this.failureStats[item.id] = 0;
                    }
                    this.failureStats[item.id]++;
                }

                this.currentItem = null;

                const processingDelay = getRandomDelay(
                    this.config.PROCESSING_DELAY_MIN,
                    this.config.PROCESSING_DELAY_MAX
                );
                await delay(processingDelay);

            } catch (error) {
                logToFile(`Error in processing loop: ${error.message}`, 'error');
                await delay(this.config.ERROR_DELAY);
            }
        }
    }

    async claimBatchFromQueue() {
        try {
            const response = await makeQueueApiRequest('POST', 'queue/filter/claim', {
                instance_id: this.instanceId,
                count: this.config.CLAIM_BATCH_SIZE
            }, this.config);

            return response.items || [];
        } catch (error) {
            logToFile(`Failed to claim batch from queue: ${error.message}`, 'error');
            return [];
        }
    }

    async completeInFilterQueue(itemIds) {
        try {
            await makeQueueApiRequest('POST', 'queue/filter/complete', {
                instance_id: this.instanceId,
                items: itemIds
            }, this.config);
            logToFile(`Completed ${itemIds.length} items in filter queue`);
        } catch (error) {
            logToFile(`Failed to complete items in filter queue: ${error.message}`, 'error');
        }
    }

    async releaseToFilterQueue(itemIds) {
        try {
            await makeQueueApiRequest('POST', 'queue/filter/release', {
                instance_id: this.instanceId,
                items: itemIds
            }, this.config);
            logToFile(`Released ${itemIds.length} items back to filter queue`);
        } catch (error) {
            logToFile(`Failed to release items to filter queue: ${error.message}`, 'error');
        }
    }

    async addToValidatorQueue(steamID, username) {
        try {
            await makeQueueApiRequest('POST', 'queue/validator/add', {
                [username]: [steamID.toString()]
            }, this.config);
            logToFile(`Added ${steamID} to validator queue for user ${username}`);
        } catch (error) {
            logToFile(`Failed to add to validator queue: ${error.message}`, 'error');
            throw error;
        }
    }

    async processSteamIDWithRetries(steamID64, maxRetries) {
        let attempts = 0;
        let lastError = null;
        let processResult = null;

        while (attempts < maxRetries) {
            attempts++;
            try {
                const result = await this.fetchAndCheckProfile(steamID64);
                processResult = { success: true, ...result };
                break;
            } catch (error) {
                lastError = error;
                logToFile(`Attempt ${attempts} failed for ${steamID64}: ${error.message}`, 'error');
                if (attempts < maxRetries) {
                    await delay(this.config.ERROR_DELAY);
                }
            }
        }

        if (!processResult) {
            processResult = { success: false, error: lastError };
        }

        let markingSucceeded = false;
        if (processResult.success) {
            markingSucceeded = await markSteamIdProcessedWithRetries(steamID64, this.config);
            processResult.markingSucceeded = markingSucceeded;
        }

        return processResult;
    }

    fetchAndCheckProfile(steamID64) {
        return new Promise((resolve, reject) => {
            let steamIDObj;
            let accountID;

            try {
                steamIDObj = new SteamID(steamID64.toString());
                accountID = steamIDObj.accountid;

                if (!accountID || accountID === 0) {
                    reject(new Error(`Invalid Steam ID or could not extract account ID from ${steamID64}`));
                    return;
                }

                if (steamIDObj.type !== SteamID.Type.INDIVIDUAL) {
                    reject(new Error(`Steam ID ${steamID64} is not an individual account`));
                    return;
                }
            } catch (error) {
                reject(new Error(`SteamID construction error for ${steamID64}: ${error.message}`));
                return;
            }

            let requestTimeout = setTimeout(() => {
                this.consecutiveTimeouts++;
                logToFile(`Request timeout for ${steamID64} (${this.consecutiveTimeouts} consecutive)`, 'error');

                if (this.consecutiveTimeouts >= this.config.MAX_CONSECUTIVE_TIMEOUTS) {
                    logToFile(`Too many consecutive timeouts (${this.consecutiveTimeouts}), triggering connection recovery`, 'error');
                    this.connectionManager.handleConnectionTimeout();
                }

                reject(new Error('Request timeout'));
            }, this.config.REQUEST_TIMEOUT);

            this.csgo.requestPlayersProfile(steamIDObj, (profile) => {
                clearTimeout(requestTimeout);

                this.consecutiveTimeouts = 0;

                try {
                    const result = this.checkProfile(steamID64, profile);
                    resolve({
                        success: true,
                        passed: result.passedChecks,
                        filterReason: result.filterReason,
                        ...result
                    });
                } catch (error) {
                    reject(error);
                }
            });
        });
    }

    checkProfile(steamID64, profile) {
        if (!profile) {
            throw new Error('No profile data received');
        }

        const medals = profile.medals?.display_items_defidx || [];
        const commend = profile.commendation || {};
        const totalCommendations =
            (commend.cmd_friendly || 0) +
            (commend.cmd_teaching || 0) +
            (commend.cmd_leader || 0);

        const unwantedMedals = new Set([
            4960, 6111, 6112, 6123, 6126, 6129, 4918, 4555, 4759, 6101, 4687,
            6113, 6106, 6125, 4886, 4853, 4703, 4552, 960, 4959, 4762, 4919,
            4828, 4800, 4761, 4626, 4986, 4873, 6127, 6128, 4799, 4702, 909,
            4550, 6105, 4798, 4553, 4760, 4958, 6114, 4884, 4701, 4700, 6124,
            4885, 6130, 4690, 6115, 4691, 6131, 4887, 935, 912, 908, 902, 4552, 968,
            952, 946, 6034, 6117, 6116, 6120, 6109, 6104, 6108, 6118, 4623, 4851
        ]);

        let passed = true;
        let filterReason = null;

        if (totalCommendations >= 100) {
            passed = false;
            filterReason = `commendations >= 100 (${totalCommendations})`;
        } else if (!medals.includes(874)) {
            passed = false;
            filterReason = "missing medal 874";
        } else if (medals.length < 3) {
            passed = false;
            filterReason = `less than 3 medals (has ${medals.length})`;
        } else if (medals.find(m => unwantedMedals.has(m)) !== undefined) {
            const firstUnwanted = medals.find(m => unwantedMedals.has(m));
            passed = false;
            filterReason = `has unwanted medal: ${firstUnwanted}`;
        }

        const resultMessage = passed ?
            `PASS ${steamID64} - Passed filters` :
            `FAIL ${steamID64} - Failed (${filterReason})`;

        logToFile(resultMessage);

        return {
            passedChecks: passed,
            filterReason: filterReason,
            profileData: {
                account_id: profile.account_id,
                steam_id: steamID64,
                commendations: commend,
                medals: medals,
                timestamp: new Date().toISOString()
            }
        };
    }

    getStats() {
        const uptime = (Date.now() - this.sessionStartTime) / 1000;
        const avgRate = uptime > 0 ? this.requestCount / uptime : 0;

        return {
            running: this.running,
            processing_active: this.processingActive,
            instance_id: this.instanceId,
            current_batch_size: this.currentBatch.length,
            current_item: this.currentItem ? this.currentItem.id : null,
            requests_processed: this.requestCount,
            consecutive_timeouts: this.consecutiveTimeouts,
            session_uptime_seconds: Math.round(uptime),
            avg_requests_per_second: avgRate.toFixed(2),
            last_success_ago_seconds: Math.round((Date.now() - this.lastSuccessTime) / 1000),
            cooldown_info: this.connectionManager.getCooldownInfo(),
            timestamp: new Date().toISOString()
        };
    }

    async stop() {
        if (!this.running) {
            return;
        }

        logToFile('Stopping Queue-Based Steam ID Filter Service Worker...');
        this.running = false;
        this.processingActive = false;

        if (this.connectionManager) {
            this.connectionManager.clearConnectionTimer();
            logToFile('Connection manager cleanup completed');
        }

        // Collect all items to release (deduplicated)
        const itemsToRelease = new Set();

        if (this.currentBatch && this.currentBatch.length > 0) {
            for (const item of this.currentBatch) {
                itemsToRelease.add(item.id);
            }
            logToFile(`Preparing to release ${this.currentBatch.length} items from current batch`);
        }

        if (this.currentItem) {
            itemsToRelease.add(this.currentItem.id);
            logToFile(`Preparing to release current item ${this.currentItem.id}`);
        }

        const releaseArray = Array.from(itemsToRelease);
        if (releaseArray.length > 0) {
            try {
                logToFile(`Releasing ${releaseArray.length} claimed items back to filter queue on shutdown...`);
                await this.releaseToFilterQueue(releaseArray);
                logToFile(`Released ${releaseArray.length} items back to filter queue`);
            } catch (error) {
                logToFile(`Failed to release items on shutdown: ${error.message}`, 'error');
            }
        }

        try {
            if (this.steamClient.steamID) {
                this.steamClient.logOff();
                logToFile('Steam client logged off');
            }
        } catch (error) {
            logToFile(`Error during Steam logout: ${error.message}`, 'error');
        }

        const stats = this.getStats();
        logToFile(`Final session stats: ${stats.requests_processed} requests in ${stats.session_uptime_seconds}s (${stats.avg_requests_per_second} req/s)`);

        logToFile('Filter service stopped');
    }

    isRunning() {
        return this.running && this.processingActive;
    }
}

module.exports = FilterService;
