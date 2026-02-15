// services/gc_filter_worker/main.js - Dedicated Game Coordinator filter service (Docker)
const fs = require('fs');
const path = require('path');
const http = require('http');
const FilterService = require('./workers/filter-service');
const CooldownStateManager = require('./utils/cooldown-api');

// Environment detection
const IS_RENDER = !!process.env.RENDER;
const LOG_DIR = path.join(__dirname, 'logs');

// Configuration
const CONFIG = {
    LOG_DIR,

    // Escalating cooldown levels (in minutes)
    COOLDOWN_LEVELS: [
        0,           // Level 0: No cooldown (first attempt)
        30,          // Level 1: 30 minutes
        60,          // Level 2: 1 hour
        120,         // Level 3: 2 hours
        240,         // Level 4: 4 hours
        480          // Level 5: 8 hours (maximum)
    ]
};

// Validate required environment variables
function validateEnv() {
    const required = [
        'GC_FILTER_WORKER_INSTANCE_ID',
        'STEAM_USERNAME',
        'STEAM_PASSWORD',
        'STEAM_SHARED_SECRET',
        'NODE_API_SERVICE_URL',
        'LINK_HARVESTER_API_KEY',
        'MARK_PROCESSED_API_URL'
    ];

    const missing = required.filter(key => !process.env[key]);
    if (missing.length > 0) {
        console.error(`FATAL: Missing required environment variables: ${missing.join(', ')}`);
        process.exit(1);
    }
}

// Ensure directories exist
function initializeEnvironment() {
    if (!IS_RENDER) {
        fs.mkdirSync(CONFIG.LOG_DIR, { recursive: true });
    }
}

// Helper functions
function delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

function logToFile(message, type = 'info') {
    const timestamp = new Date().toISOString();
    const logMessage = `[${timestamp}] [GC-WORKER] ${message}\n`;

    console.log(logMessage.trim());

    if (!IS_RENDER) {
        const logFile = type === 'error' ? 'gc_worker_error.log' : 'gc_worker_main.log';
        try {
            fs.appendFileSync(path.join(CONFIG.LOG_DIR, logFile), logMessage);
        } catch (err) {
            // Silently ignore file write errors
        }
    }
}

// Cooldown state management
async function loadCooldownStateAsync(cooldownStateManager) {
    try {
        return await cooldownStateManager.load();
    } catch (error) {
        logToFile(`Error loading cooldown state: ${error.message}`, 'error');
        return { lastBanTime: 0, totalBanCount: 0, cooldownLevel: 0 };
    }
}

function calculateCooldownEndTime(cooldownState) {
    if (!cooldownState.lastBanTime || cooldownState.cooldownLevel === 0) {
        return 0;
    }

    const cooldownMinutes = CONFIG.COOLDOWN_LEVELS[cooldownState.cooldownLevel] || 0;
    return cooldownState.lastBanTime + (cooldownMinutes * 60 * 1000);
}

function getRemainingCooldownTime(cooldownState) {
    const endTime = calculateCooldownEndTime(cooldownState);
    return Math.max(0, endTime - Date.now());
}

function getCooldownLevelInfo(level) {
    const minutes = CONFIG.COOLDOWN_LEVELS[level] || 0;
    const hours = minutes / 60;
    return { level, minutes, hours };
}

// Health server for Render and monitoring
function startHealthServer() {
    const port = parseInt(process.env.PORT) || 10000;

    const server = http.createServer((req, res) => {
        if (req.url === '/health' || req.url === '/') {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({
                status: 'ok',
                service: 'gc-filter-worker',
                instance: process.env.GC_FILTER_WORKER_INSTANCE_ID,
                uptime: process.uptime(),
                timestamp: new Date().toISOString()
            }));
        } else {
            res.writeHead(404);
            res.end();
        }
    });

    server.listen(port, () => {
        logToFile(`Health server listening on port ${port}`);
    });

    return server;
}

// Main service class
class GCFilterWorker {
    constructor() {
        this.filterWorker = null;
        this.running = false;
        this.filterWorkerRunning = false;
        this.filterRestartTimer = null;

        this.instanceId = process.env.GC_FILTER_WORKER_INSTANCE_ID;
        logToFile(`Instance ID: ${this.instanceId}`);

        this.cooldownStateManager = new CooldownStateManager(this.instanceId, {
            QUEUE_API_URL: process.env.NODE_API_SERVICE_URL,
            API_KEY: process.env.LINK_HARVESTER_API_KEY
        });

        this.setupEventHandlers();
    }

    setupEventHandlers() {
        process.on('SIGINT', () => {
            logToFile('Received SIGINT, shutting down gracefully...');
            this.shutdown();
        });

        process.on('SIGTERM', () => {
            logToFile('Received SIGTERM, shutting down gracefully...');
            this.shutdown();
        });

        process.on('uncaughtException', (error) => {
            logToFile(`Uncaught exception: ${error.message}`, 'error');
            logToFile(`Stack: ${error.stack}`, 'error');
            this.shutdown();
        });

        process.on('unhandledRejection', (reason, promise) => {
            logToFile(`Unhandled rejection at ${promise}: ${reason}`, 'error');
        });
    }

    async start() {
        if (this.running) {
            logToFile('Service is already running');
            return;
        }

        this.running = true;
        logToFile('Starting Game Coordinator Filter Worker');
        logToFile('================================================================');

        try {
            initializeEnvironment();

            logToFile('');
            logToFile('SERVICE PURPOSE: Steam GC Filtering (Rate-Limited Operation)');
            logToFile('WORKFLOW:');
            logToFile('1. Claims IDs from Redis filter queue via node_api_service');
            logToFile('2. Checks profiles using Steam Game Coordinator');
            logToFile('3. Passes qualifying IDs to validator queue');
            logToFile('4. Can run multiple instances with different Steam accounts');
            logToFile('');
            logToFile('ESCALATING COOLDOWN STRATEGY:');
            CONFIG.COOLDOWN_LEVELS.forEach((minutes, level) => {
                const hours = minutes === 0 ? '0 (no cooldown)' : minutes < 60 ? `${minutes}min` : `${minutes/60}h`;
                logToFile(`Level ${level}: ${hours}`);
            });
            logToFile('Strategy: 30min -> 1h -> 2h -> 4h -> 8h (resets to 30min on success or max)');
            logToFile('');

            await this.checkAndStartFilterService();
            this.startFilterWorkerMonitoring();

            logToFile('GC Filter Worker started successfully!');
            logToFile('Check logs in: logs/');
            logToFile(`Cooldown state persisted in Redis (instance: ${this.instanceId})`);

        } catch (error) {
            logToFile(`Failed to start service: ${error.message}`, 'error');
            this.shutdown();
        }
    }

    async checkAndStartFilterService() {
        // Check for explicit cooldown reset
        const shouldResetCooldown = process.env.RESET_COOLDOWN === 'true' || process.argv.includes('--reset-cooldown');

        if (shouldResetCooldown) {
            logToFile('Cooldown reset requested - clearing previous ban state');
            await this.clearCooldownState();
            logToFile('Starting from clean slate with cooldown level 0');
            this.startFilterWorker();
            return;
        }

        const cooldownState = await loadCooldownStateAsync(this.cooldownStateManager);
        const remainingCooldown = getRemainingCooldownTime(cooldownState);
        const cooldownInfo = getCooldownLevelInfo(cooldownState.cooldownLevel);

        if (remainingCooldown > 0) {
            const remainingHours = (remainingCooldown / (60 * 60 * 1000)).toFixed(1);
            const remainingMinutes = Math.ceil(remainingCooldown / (60 * 1000));
            const restartTime = new Date(Date.now() + remainingCooldown);

            logToFile('Filter Service in escalating cooldown period', 'error');
            logToFile(`Cooldown Info:`, 'error');
            logToFile(`   - Current level: ${cooldownInfo.level} (${cooldownInfo.minutes}min / ${cooldownInfo.hours}h)`, 'error');
            logToFile(`   - Remaining: ${remainingMinutes}min / ${remainingHours}h`, 'error');
            logToFile(`   - Restart at: ${restartTime.toISOString()}`, 'error');
            logToFile(`   - Total bans: ${cooldownState.totalBanCount}`, 'error');

            const nextLevel = Math.min(cooldownState.cooldownLevel + 1, CONFIG.COOLDOWN_LEVELS.length - 1);
            const nextCooldownInfo = getCooldownLevelInfo(nextLevel);
            if (nextLevel > cooldownState.cooldownLevel) {
                logToFile(`   - Next failure -> Level ${nextLevel} (${nextCooldownInfo.minutes}min / ${nextCooldownInfo.hours}h)`, 'error');
            } else {
                logToFile(`   - At maximum cooldown level`, 'error');
            }

            this.scheduleFilterRestart(remainingCooldown);
        } else {
            if (cooldownState.totalBanCount > 0) {
                logToFile(`Cooldown expired, resuming from level ${cooldownState.cooldownLevel} after ${cooldownState.totalBanCount} previous bans`);
            }
            this.startFilterWorker();
        }
    }

    async clearCooldownState() {
        try {
            await this.cooldownStateManager.clear();
            logToFile('Cooldown state cleared (Redis + file)');
        } catch (error) {
            logToFile(`Error clearing cooldown state: ${error.message}`, 'error');
        }
    }

    async startFilterWorker() {
        if (this.filterWorkerRunning) {
            logToFile('Filter worker is already running');
            return;
        }

        logToFile('Starting Game Coordinator Filter Service Worker...');

        try {
            this.filterWorker = new FilterService();
            await this.filterWorker.start();
            this.filterWorkerRunning = true;

            logToFile('Filter Service Worker started successfully');
        } catch (error) {
            logToFile(`Failed to start Filter Service Worker: ${error.message}`, 'error');
            this.scheduleFilterRestart(60000);
        }
    }

    scheduleFilterRestart(delayMs) {
        if (this.filterRestartTimer) {
            clearTimeout(this.filterRestartTimer);
        }

        const restartTime = new Date(Date.now() + delayMs);
        const delayMinutes = Math.ceil(delayMs / (60 * 1000));
        const delayHours = (delayMs / (60 * 60 * 1000)).toFixed(1);

        if (delayMs < 60 * 60 * 1000) {
            logToFile(`Filter worker restart scheduled for ${restartTime.toISOString()} (${delayMinutes}min from now)`);
        } else {
            logToFile(`Filter worker restart scheduled for ${restartTime.toISOString()} (${delayHours}h from now)`);
        }

        this.filterRestartTimer = setTimeout(async () => {
            const cooldownState = await loadCooldownStateAsync(this.cooldownStateManager);
            const cooldownInfo = getCooldownLevelInfo(cooldownState.cooldownLevel);
            logToFile(`Cooldown level ${cooldownInfo.level} expired, restarting Filter Service Worker...`);
            this.startFilterWorker();
        }, delayMs);
    }

    startFilterWorkerMonitoring() {
        const MONITOR_INTERVAL = 30000;

        setInterval(() => {
            this.monitorFilterWorker();
        }, MONITOR_INTERVAL);

        logToFile('Filter worker monitoring started');
    }

    monitorFilterWorker() {
        if (!this.running) return;

        if (!this.filterWorkerRunning || !this.filterWorker) {
            logToFile('Filter worker not running - starting...');
            setTimeout(() => {
                if (this.running && !this.filterWorkerRunning) {
                    this.startFilterWorker();
                }
            }, 2000);
            return;
        }

        try {
            if (this.filterWorker && typeof this.filterWorker.isRunning === 'function') {
                const isRunning = this.filterWorker.isRunning();

                if (!isRunning && this.filterWorker.isBanned) {
                    const banEndTime = this.filterWorker.banEndTime || 0;
                    const now = Date.now();

                    if (now >= banEndTime) {
                        logToFile('Ban period expired, restarting filter worker...');
                        this.filterWorkerRunning = false;
                        this.filterWorker = null;

                        setTimeout(() => {
                            if (this.running) {
                                this.startFilterWorker();
                            }
                        }, 5000);
                    }
                    return;
                }

                if (!isRunning && !this.filterWorker.isBanned) {
                    logToFile('Filter worker died unexpectedly (not banned) - restarting...');
                    this.filterWorkerRunning = false;
                    this.filterWorker = null;

                    setTimeout(() => {
                        if (this.running) {
                            this.startFilterWorker();
                        }
                    }, 5000);
                }
            }
        } catch (error) {
            logToFile(`Error checking filter worker status: ${error.message}`, 'error');
        }
    }

    async shutdown() {
        if (!this.running) {
            return;
        }

        logToFile('Shutting down GC Filter Worker...');
        this.running = false;

        if (this.filterRestartTimer) {
            clearTimeout(this.filterRestartTimer);
            this.filterRestartTimer = null;
            logToFile('Cancelled pending filter worker restart');
        }

        if (this.filterWorker && typeof this.filterWorker.stop === 'function') {
            try {
                logToFile('Stopping filter worker...');
                await this.filterWorker.stop();
            } catch (error) {
                logToFile(`Error stopping filter worker: ${error.message}`, 'error');
            }
        }

        this.filterWorkerRunning = false;

        logToFile('Service stopped - cleanup complete');

        setTimeout(() => {
            process.exit(0);
        }, 2000);
    }
}

// Main execution
(async () => {
    validateEnv();
    startHealthServer();
    const service = new GCFilterWorker();
    await service.start();
})();
