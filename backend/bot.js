import sqlite3 from "sqlite3";
import { open } from "sqlite";
import dotenv from "dotenv";
import puppeteer from "puppeteer-extra";
import StealthPlugin from "puppeteer-extra-plugin-stealth";
import fetch from "node-fetch";
import { Pool } from "pg";
import { setTimeout as sleep } from "timers/promises";
import { cities } from './cities.js';

dotenv.config();

// Add Buffer polyfill for browser environment
if (typeof window !== 'undefined' && !window.Buffer) {
  window.Buffer = Buffer;
}

// CONFIG - Optimized for CLEAN OUTPUT
const TELEGRAM_TOKEN = process.env.TELEGRAM_TOKEN;
const CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const DATABASE_URL = process.env.DATABASE_URL;
const MAX_MESSAGES_PER_QUERY = parseInt(process.env.MAX_MESSAGES_PER_QUERY || "52", 10);
const RECENT_URL_CACHE_SIZE = parseInt(process.env.RECENT_URL_CACHE_SIZE || "800", 10);
const POLLING_INTERVAL_MINUTES = parseInt(process.env.POLLING_INTERVAL_MINUTES || "15", 10);
const BROWSER_TIMEOUT = parseInt(process.env.BROWSER_TIMEOUT || "20000", 10);
const QUERIES_PER_CYCLE = parseInt(process.env.QUERIES_PER_CYCLE || "10", 10);
const MESSAGES_PER_MINUTE = parseInt(process.env.MESSAGES_PER_MINUTE || "100", 10);

// TEST MODE
const TEST_MODE = process.env.TEST_MODE === "true" || false;

// Global state management
let pool = null;
let browserInstance = null;
let lastQueryHash = null;
let isScraping = false;
let isQuietHours = false;
let isShuttingDown = false;
let resourceLock = false;
let messageCounter = 0;
let lastMinuteReset = Date.now();
let poolEnded = false;

// Interval references
const intervals = {
  polling: null,
  periodicScraping: null,
  healthMonitor: null,
  cleanup: null,
  quietHours: null,
  rateLimitReset: null
};

// MANUAL QUIET HOURS CONFIGURATION
const manualQuietHours = {
  enabled: false,
  startHour: 0,
  startMinute: 0,
  endHour: 4,
  endMinute: 0
};

// Rate limiting for Telegram
class RateLimiter {
  constructor(maxPerMinute) {
    this.maxPerMinute = maxPerMinute;
    this.count = 0;
    this.lastReset = Date.now();
  }

  async waitIfNeeded() {
    const now = Date.now();
    if (now - this.lastReset >= 60000) {
      this.count = 0;
      this.lastReset = now;
    }

    if (this.count >= this.maxPerMinute) {
      const waitTime = 60000 - (now - this.lastReset);
      console.log(`⏳ Rate limit reached, waiting ${Math.round(waitTime/1000)}s...`);
      await sleep(waitTime);
      this.count = 0;
      this.lastReset = now;
    }

    this.count++;
    return true;
  }

  reset() {
    this.count = 0;
    this.lastReset = Date.now();
  }
}

const rateLimiter = new RateLimiter(MESSAGES_PER_MINUTE);

// Simple mutex implementation
async function acquireLock() {
  while (resourceLock) {
    await sleep(50);
  }
  resourceLock = true;
  return true;
}

function releaseLock() {
  resourceLock = false;
}

// Generate optimized interval for stability (3-5 minutes)
function getOptimizedScrapingInterval() {
  return Math.floor(Math.random() * (5 - 3 + 1) + 3) * 60 * 1000;
}

// Database connection with retry logic
const createPoolWithRetry = async (retries = 2, delay = 2000) => {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      const testPool = new Pool({
        connectionString: DATABASE_URL,
        ssl: { rejectUnauthorized: false },
        max: 1,
        idleTimeoutMillis: 15000,
        connectionTimeoutMillis: 5000,
      });
      
      const client = await testPool.connect();
      await client.query('SELECT 1');
      client.release();
      
      console.log('✅ Database connection established');
      poolEnded = false;
      return testPool;
    } catch (error) {
      console.error(`Database connection attempt ${attempt}/${retries} failed:`, error.message);
      if (attempt === retries) throw error;
      await sleep(delay * attempt);
    }
  }
};

// Initialize PostgreSQL database schema
async function initializePostgresSchema() {
  let client;
  try {
    client = await pool.connect();
    
    await client.query(`
      CREATE TABLE IF NOT EXISTS sent_messages (
        id SERIAL PRIMARY KEY,
        product_url TEXT UNIQUE NOT NULL,
        query_id INTEGER NOT NULL,
        sent_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
      );
      
      CREATE TABLE IF NOT EXISTS queries (
        id SERIAL PRIMARY KEY,
        term TEXT NOT NULL,
        min INTEGER NOT NULL,
        max INTEGER NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
      );
      
      CREATE TABLE IF NOT EXISTS keywords (
        id SERIAL PRIMARY KEY,
        word TEXT NOT NULL,
        "queryId" INTEGER NOT NULL REFERENCES queries(id) ON DELETE CASCADE,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
      );
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS idx_sent_messages_url_query ON sent_messages(product_url, query_id);
      CREATE INDEX IF NOT EXISTS idx_sent_messages_sent_at ON sent_messages(sent_at);
    `);

    console.log('✅ PostgreSQL schema initialized');
  } catch (error) {
    console.error('Error initializing PostgreSQL schema:', error);
    throw error;
  } finally {
    if (client) client.release();
  }
}

// Check if a message has been sent (SILENT VERSION)
async function hasMessageBeenSent(productUrl) {
  if (!pool || poolEnded) {
    return false;
  }
  
  let client;
  try {
    client = await pool.connect();
    const result = await client.query(
      'SELECT 1 FROM sent_messages WHERE product_url = $1 LIMIT 1',
      [productUrl]
    );
    return result.rows.length > 0;
  } catch (error) {
    return false;
  } finally {
    if (client) client.release();
  }
}

// Mark a message as sent (SILENT VERSION)
async function markMessageAsSent(productUrl, queryId) {
  if (!pool || poolEnded) {
    return false;
  }
  
  let client;
  try {
    client = await pool.connect();
    await client.query(
      'INSERT INTO sent_messages (product_url, query_id) VALUES ($1, $2) ON CONFLICT (product_url) DO NOTHING',
      [productUrl, queryId]
    );
    return true;
  } catch (error) {
    return false;
  } finally {
    if (client) client.release();
  }
}

// Clear all sent messages
async function clearAllSentMessages() {
  if (!pool || poolEnded) {
    console.error('Database not available');
    return false;
  }
  
  let client;
  try {
    client = await pool.connect();
    const result = await client.query('DELETE FROM sent_messages');
    console.log(`🗑️ Cleared ${result.rowCount} sent messages from database`);
    recentUrls.clear();
    console.log('🗑️ Cleared recent URLs cache');
    return true;
  } catch (error) {
    console.error('Error clearing sent messages:', error);
    return false;
  } finally {
    if (client) client.release();
  }
}

// Delete sent messages for a specific query ID
async function deleteSentMessagesForQuery(queryId) {
  if (!pool || poolEnded) return 0;
  
  let client;
  try {
    client = await pool.connect();
    const result = await client.query(
      'DELETE FROM sent_messages WHERE query_id = $1',
      [queryId]
    );
    return result.rowCount;
  } catch (error) {
    console.error('Error deleting sent messages:', error);
    return 0;
  } finally {
    if (client) client.release();
  }
}

// Clean up old sent messages (older than 15 days)
async function cleanupOldSentMessages() {
  if (!pool || poolEnded) return 0;
  
  let client;
  try {
    client = await pool.connect();
    const result = await client.query(
      'DELETE FROM sent_messages WHERE sent_at < NOW() - INTERVAL \'15 days\''
    );
    console.log(`Cleaned up ${result.rowCount} old sent messages`);
    return result.rowCount;
  } catch (error) {
    console.error('Error cleaning up old sent messages:', error);
    return 0;
  } finally {
    if (client) client.release();
  }
}

// Puppeteer stealth
puppeteer.use(StealthPlugin());

// User agents
const userAgents = [
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.5735.199 Safari/537.36',
  'Mozilla/5.0 (Macintosh; Intel Mac OS X 12_6) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.5735.199 Safari/537.36',
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:115.0) Gecko/20100101 Firefox/115.0'
];

const getRandomUserAgent = () => userAgents[Math.floor(Math.random() * userAgents.length)];

// MANUAL QUIET HOURS CONTROL FUNCTIONS
function setQuietHours(startHour, startMinute, endHour, endMinute) {
  manualQuietHours.startHour = startHour;
  manualQuietHours.startMinute = startMinute;
  manualQuietHours.endHour = endHour;
  manualQuietHours.endMinute = endMinute;
  manualQuietHours.enabled = true;
  
  console.log(`🎛️ Manual quiet hours set: ${startHour.toString().padStart(2, '0')}:${startMinute.toString().padStart(2, '0')} - ${endHour.toString().padStart(2, '0')}:${endMinute.toString().padStart(2, '0')}`);
}

function disableQuietHours() {
  manualQuietHours.enabled = false;
  console.log('🎛️ Manual quiet hours disabled');
}

function enableQuietHours() {
  manualQuietHours.enabled = true;
  console.log('🎛️ Manual quiet hours enabled');
}

function getQuietHoursStatus() {
  return {
    enabled: manualQuietHours.enabled,
    startTime: `${manualQuietHours.startHour.toString().padStart(2, '0')}:${manualQuietHours.startMinute.toString().padStart(2, '0')}`,
    endTime: `${manualQuietHours.endHour.toString().padStart(2, '0')}:${manualQuietHours.endMinute.toString().padStart(2, '0')}`,
    currentlyInQuietHours: isDuringQuietHours()
  };
}

// Timezone handling for Poland (CET/CEST) with manual control
function isDuringQuietHours() {
  const now = new Date();
  const polandTime = new Date(now.toLocaleString("en-US", { timeZone: "Europe/Warsaw" }));
  const hours = polandTime.getHours();
  const minutes = polandTime.getMinutes();
  const currentTimeInMinutes = hours * 60 + minutes;
  
  const startTimeInMinutes = manualQuietHours.startHour * 60 + manualQuietHours.startMinute;
  const endTimeInMinutes = manualQuietHours.endHour * 60 + manualQuietHours.endMinute;
  
  let isQuiet = false;
  
  if (manualQuietHours.enabled) {
    if (endTimeInMinutes > startTimeInMinutes) {
      isQuiet = currentTimeInMinutes >= startTimeInMinutes && currentTimeInMinutes < endTimeInMinutes;
    } else {
      isQuiet = currentTimeInMinutes >= startTimeInMinutes || currentTimeInMinutes < endTimeInMinutes;
    }
  }
  
  return isQuiet;
}

function getNextActivationTime() {
  const now = new Date();
  const polandTime = new Date(now.toLocaleString("en-US", { timeZone: "Europe/Warsaw" }));
  const nextActivation = new Date(polandTime);
  
  const currentTimeInMinutes = polandTime.getHours() * 60 + polandTime.getMinutes();
  const endTimeInMinutes = manualQuietHours.endHour * 60 + manualQuietHours.endMinute;
  
  if (manualQuietHours.enabled && isDuringQuietHours()) {
    nextActivation.setHours(manualQuietHours.endHour, manualQuietHours.endMinute, 0, 0);
    
    if (nextActivation <= polandTime) {
      nextActivation.setDate(nextActivation.getDate() + 1);
    }
  } else {
    nextActivation.setHours(manualQuietHours.startHour, manualQuietHours.startMinute, 0, 0);
    
    if (nextActivation <= polandTime) {
      nextActivation.setDate(nextActivation.getDate() + 1);
    }
  }
  
  return nextActivation;
}

function formatTimeUntil(targetDate) {
  const now = new Date();
  const diff = targetDate - now;
  const hours = Math.floor(diff / (1000 * 60 * 60));
  const minutes = Math.floor((diff % (1000 * 60 * 60)) / (1000 * 60));
  const seconds = Math.floor((diff % (1000 * 60)) / 1000);
  
  if (hours > 0) {
    return `${hours}h ${minutes}m ${seconds}s`;
  } else {
    return `${minutes}m ${seconds}s`;
  }
}

// Generate hash for queries to detect changes
function generateQueryHash(queries) {
  let hash = 0;
  for (let i = 0; i < queries.length; i++) {
    const q = queries[i];
    const str = `${q.id}${q.term}${q.min}${q.max}${q.exclude_keywords?.join('') || ''}`;
    for (let j = 0; j < str.length; j++) {
      hash = ((hash << 5) - hash) + str.charCodeAt(j);
      hash = hash & hash;
    }
  }
  return hash.toString();
}

// Recent URL cache (SILENT VERSION)
class RecentUrlCache {
  constructor(maxSize, ttlMinutes = 30) {
    this.maxSize = maxSize;
    this.ttl = ttlMinutes * 60 * 1000;
    this.map = new Map();
    this.cleanupCounter = 0;
  }

  has(url) {
    const entry = this.map.get(url);
    if (!entry) return false;
    
    if (Date.now() - entry.timestamp > this.ttl) {
      this.map.delete(url);
      return false;
    }
    
    return true;
  }

  add(url) {
    this.cleanupCounter++;
    if (this.cleanupCounter >= 50) {
      this.cleanup();
      this.cleanupCounter = 0;
    }
    
    this.map.set(url, { timestamp: Date.now() });
    
    if (this.map.size > this.maxSize) {
      const oldestKey = Array.from(this.map.entries())
        .reduce((oldest, [key, value]) => 
          value.timestamp < this.map.get(oldest).timestamp ? key : oldest, 
        this.map.keys().next().value);
      this.map.delete(oldestKey);
    }
  }

  cleanup() {
    const now = Date.now();
    for (const [key, value] of this.map.entries()) {
      if (now - value.timestamp > this.ttl) {
        this.map.delete(key);
      }
    }
  }

  clear() {
    this.map.clear();
  }

  getSize() {
    return this.map.size;
  }
}

const recentUrls = new RecentUrlCache(RECENT_URL_CACHE_SIZE);

// Exponential backoff function
function exponentialBackoffDelay(attempt, baseDelay = 1000) {
  return Math.min(baseDelay * Math.pow(2, attempt - 1), 20000);
}

// Fetch queries with keywords for exclusion
async function fetchAllQueriesWithKeywords(retries = 2) {
  if (!pool || poolEnded) {
    console.error('Database pool not available for fetchAllQueriesWithKeywords');
    return [];
  }
  
  for (let attempt = 1; attempt <= retries; attempt++) {
    let client;
    try {
      client = await pool.connect();
      
      const res = await client.query(`
        SELECT 
          q.id, 
          q.term, 
          q.min, 
          q.max,
          COALESCE(
            ARRAY_AGG(k.word) FILTER (WHERE k.word IS NOT NULL),
            '{}'
          ) as exclude_keywords
        FROM queries q
        LEFT JOIN keywords k ON q.id = k."query_id"
        GROUP BY q.id, q.term, q.min, q.max
        ORDER BY q.id ASC
      `);
      
      console.log(`Fetched ${res.rows.length} queries with exclusion keywords from database`);
      
      return res.rows;
    } catch (error) {
      console.error(`Error fetching queries with keywords (attempt ${attempt}/${retries}):`, error.message);
      
      if (error.code === '57P01' || error.message.includes('terminated') || error.message.includes('timeout')) {
        try {
          if (pool && !poolEnded) {
            await pool.end().catch(() => {});
            poolEnded = true;
          }
          pool = await createPoolWithRetry(1, 1000);
        } catch (reconnectError) {
          console.error('Failed to reconnect pool:', reconnectError.message);
        }
      }
      
      if (attempt === retries) throw error;
      await sleep(exponentialBackoffDelay(attempt));
    } finally {
      if (client) client.release();
    }
  }
  return [];
}

// Filter listings based on exclusion keywords
function filterListingsByExclusions(listings, excludeKeywords) {
  if (!excludeKeywords || excludeKeywords.length === 0) {
    return listings;
  }
  
  const excludePatterns = excludeKeywords.map(k => k.toLowerCase().trim());
  const filteredListings = listings.filter(listing => {
    const title = listing.title.toLowerCase();
    return !excludePatterns.some(pattern => title.includes(pattern));
  });
  
  console.log(`Filtered ${listings.length} -> ${filteredListings.length} listings after excluding keywords`);
  return filteredListings;
}

// Strict city matching
function filterListingsByCity(listings, cities) {
  if (!Array.isArray(cities) || cities.length === 0) return listings;

  const normalizedCities = new Set(cities.map(c => c.toLowerCase().trim()));

  return listings.filter(listing => {
    if (!listing.location) return false;

    const locationNormalized = listing.location.toLowerCase().trim();
    let cityPart = locationNormalized;
    
    const lastDashIndex = locationNormalized.lastIndexOf("-");
    if (lastDashIndex !== -1) {
      cityPart = locationNormalized.substring(0, lastDashIndex).trim();
    }

    const commaIndex = cityPart.indexOf(",");
    if (commaIndex !== -1) {
      cityPart = cityPart.substring(0, commaIndex).trim();
    }

    return normalizedCities.has(cityPart);
  });
}

// Send to Telegram with retry logic and rate limiting (SILENT VERSION)
async function sendToTelegram(message, retries = 2) {
  if (!TELEGRAM_TOKEN || !CHAT_ID) {
    console.error("❌ Telegram credentials not set");
    return false;
  }

  await rateLimiter.waitIfNeeded();

  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 5000);
      
      const response = await fetch(`https://api.telegram.org/bot${TELEGRAM_TOKEN}/sendMessage`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          chat_id: CHAT_ID,
          text: message,
          parse_mode: "HTML",
          disable_web_page_preview: true,
        }),
        signal: controller.signal
      });

      clearTimeout(timeout);

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}: ${response.statusText}`);
      }

      return true;
    } catch (err) {
      console.error(`Telegram send error (attempt ${attempt}/${retries}):`, err.message);
      if (attempt === retries) return false;
      await sleep(exponentialBackoffDelay(attempt));
    }
  }
  return false;
}

// Better URL normalization to avoid duplicate issues
function normalizeUrl(url) {
  if (!url) return '';
  
  try {
    let normalized = url.split('?')[0];
    
    if (normalized.startsWith('/')) {
      normalized = 'https://www.olx.pl' + normalized;
    }
    
    normalized = normalized.split('#')[0];
    
    return normalized;
  } catch (error) {
    return url;
  }
}

// Stable fetchListings with better URL handling and Buffer polyfill
async function fetchListings(browser, query, attempt) {
  let page = null;

  try {
    page = await browser.newPage();
    
    // Set up page with stable configuration
    await page.setUserAgent(getRandomUserAgent());
    await page.setViewport({ width: 1024, height: 768 });
    await page.setJavaScriptEnabled(true);
    await page.setDefaultNavigationTimeout(BROWSER_TIMEOUT);
    
    await page.setExtraHTTPHeaders({
      'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
      'Accept-Language': 'pl-PL,pl;q=0.9,en;q=0.8',
      'Cache-Control': 'no-cache'
    });

    // Inject Buffer polyfill to fix btloader errors
    await page.evaluateOnNewDocument(() => {
      if (typeof window.Buffer === 'undefined') {
        // Create a simple Buffer polyfill to prevent errors
        window.Buffer = {
          isBuffer: () => false,
          from: (data) => {
            if (typeof data === 'string') {
              return new TextEncoder().encode(data);
            }
            return data;
          }
        };
      }
    });

    // Less aggressive resource blocking for stability
    await page.setRequestInterception(true);
    page.on('request', (request) => {
      const resourceType = request.resourceType();
      const url = request.url();
      
      if (['font', 'media', 'imageset', 'image'].includes(resourceType) ||
          url.includes('google-analytics') ||
          url.includes('doubleclick') ||
          url.includes('facebook.com/tr') ||
          url.endsWith('.css') ||
          url.endsWith('.woff') ||
          url.endsWith('.woff2')) {
        request.abort();
      } else {
        request.continue();
      }
    });

    // Handle page errors gracefully (silent for JSON and Buffer errors)
    page.on('error', (error) => {
      // Silent handling for non-critical errors
    });

    page.on('pageerror', (error) => {
      // Only log non-JSON and non-Buffer errors
      if (!error.message.includes('JSON') && 
          !error.message.includes('jsonFeed') &&
          !error.message.includes('Buffer')) {
        console.log(`Page error: ${error.message}`);
      }
    });

    const url = `https://www.olx.pl/d/kalisz/q-${encodeURIComponent(query.term)}/?search[dist]=100&search[filter_float_price:from]=${query.min}&search[filter_float_price:to]=${query.max}`;

    console.log(`🔍 Searching: "${query.term}" (${query.min}-${query.max} PLN)`);
    
    // Robust navigation with multiple strategies
    try {
      await page.goto(url, { 
        waitUntil: 'domcontentloaded',
        timeout: 15000
      });
    } catch (navError) {
      // Silent fail for navigation timeouts
    }

    // Wait a bit for dynamic content
    await sleep(2000);

    // Check if page is still valid
    if (page.isClosed()) {
      return [];
    }

    // Robust selector detection
    const contentSelectors = [
      '[data-cy="l-card"]',
      '[data-testid="l-card"]',
      '[data-testid="adCard"]',
      '.css-1oji0bg',
      'a[href*="/d/oferta/"]',
      '[data-cy="listing-card"]'
    ];

    let listingsFound = false;
    let elementCount = 0;
    
    for (const selector of contentSelectors) {
      try {
        if (page.isClosed()) {
          break;
        }
        
        elementCount = await page.$$eval(selector, elements => elements.length);
        if (elementCount > 0) {
          listingsFound = true;
          console.log(`✅ Found ${elementCount} listings for "${query.term}"`);
          break;
        }
      } catch (e) {
        // Continue to next selector
      }
    }

    if (!listingsFound) {
      return [];
    }

    // Safe listing extraction
    let listings = [];
    try {
      if (!page.isClosed()) {
        listings = await page.evaluate(() => {
          const results = [];
          const seenUrls = new Set();
          
          const selectors = [
            '[data-cy="l-card"]',
            '[data-testid="l-card"]', 
            '[data-testid="adCard"]',
            'a[href*="/d/oferta/"]',
            'a[href*="/oferta/"]'
          ];
          
          let allElements = [];
          
          for (const selector of selectors) {
            try {
              const elements = Array.from(document.querySelectorAll(selector));
              allElements = [...allElements, ...elements];
            } catch (e) {
              // Continue with next selector
            }
          }
          
          // Remove duplicates by URL
          const uniqueElements = [];
          const urlSet = new Set();
          
          for (const element of allElements) {
            try {
              let urlElem = element.querySelector('a[href*="/oferta/"]') ||
                           element.querySelector('a[href*="/d/oferta/"]') ||
                           (element.tagName === 'A' ? element : null);
              
              if (urlElem && urlElem.href) {
                let url = urlElem.href.split('?')[0];
                if (url.includes('olx.pl') && (url.includes('/oferta/') || url.includes('/d/oferta/'))) {
                  if (!urlSet.has(url)) {
                    urlSet.add(url);
                    uniqueElements.push({ element, url });
                  }
                }
              }
            } catch (e) {
              // Skip element on error
            }
          }
          
          // Process unique elements
          for (const { element, url } of uniqueElements) {
            try {
              if (seenUrls.has(url)) continue;
              seenUrls.add(url);
              
              // Extract title
              let titleElem = element.querySelector('[data-cy="listing-item-title"]') ||
                             element.querySelector('[data-testid="ad-card-title"]') ||
                             element.querySelector('h6, h3, h4, strong') ||
                             element;
              
              // Extract price
              let priceElem = element.querySelector('[data-testid="ad-price"]') ||
                             element.querySelector('[data-cy="ad-price"]') ||
                             element.querySelector('.css-1bin9w7');

              // Extract location
              let locationElem = element.querySelector('[data-testid="location-date"]') ||
                                element.querySelector('[data-cy="listing-item-location"]') ||
                                element.querySelector('.css-1a4brun');

              const title = titleElem?.textContent?.trim() || 'No title';
              const price = priceElem ? priceElem.textContent.trim().replace(/\s+/g, ' ') : "Brak ceny";
              const location = locationElem ? locationElem.textContent.trim() : "Brak lokalizacji";

              if (title && title !== 'No title') {
                results.push({ 
                  title, 
                  price, 
                  url, 
                  location
                });
              }
            } catch (e) {
              // Skip this element
            }
          }
          
          return results;
        });
      }
    } catch (extractError) {
      listings = [];
    }

    const filteredListings = filterListingsByExclusions(listings, query.exclude_keywords);
    
    return filteredListings;
    
  } catch (err) {
    return [];
  } finally {
    // Safe page cleanup
    if (page && !page.isClosed()) {
      try {
        await page.close();
      } catch (e) {
        // Silent cleanup
      }
    }
  }
}

// Generate optimized delays for stability
function generateOptimizedDelays(totalQueries, totalMinutes = 6) {
  const totalMs = totalMinutes * 60 * 1000;
  const queriesToProcess = Math.min(totalQueries, QUERIES_PER_CYCLE);
  const baseDelay = Math.max(1000, totalMs / queriesToProcess);
  
  return Array.from({ length: queriesToProcess }, () => {
    const randomFactor = 0.5 + (Math.random() * 0.5);
    return Math.floor(baseDelay * randomFactor);
  });
}

// CLEAN VERSION: Run scraping without sent message logging
async function runScrapingForQueries(queries, reason = "scheduled") {
  if (isDuringQuietHours()) {
    console.log(`💤 Skipping scraping during quiet hours. Reason: ${reason}`);
    return;
  }
  
  if (isScraping) {
    console.log("Scraping already in progress, skipping...");
    return;
  }
  
  if (isShuttingDown) {
    console.log("Shutdown in progress, skipping scraping...");
    return;
  }
  
  await acquireLock();
  isScraping = true;
  const startTime = Date.now();
  
  try {
    console.log(`\n🔄 Starting scraping (${reason}) - ${queries.length} queries`);
    
    if (!queries.length) {
      return;
    }
    
    if (!browserInstance || !await checkBrowserHealth()) {
      console.log('Restarting browser...');
      try {
        if (browserInstance) {
          await browserInstance.close().catch(() => {});
        }
        browserInstance = await initializeBrowser();
      } catch (error) {
        console.error("Failed to restart browser:", error);
        return;
      }
    }
    
    if (!pool || poolEnded) {
      try {
        if (pool && !poolEnded) {
          await pool.end().catch(() => {});
        }
        pool = await createPoolWithRetry();
      } catch (error) {
        console.error("Failed to reconnect database:", error);
        return;
      }
    }
    
    const shuffledQueries = [...queries].sort(() => Math.random() - 0.5);
    const queriesToProcess = shuffledQueries.slice(0, QUERIES_PER_CYCLE);
    const delays = generateOptimizedDelays(queriesToProcess.length, 6);
    
    let totalSent = 0;
    let successfulQueries = 0;
    
    for (let i = 0; i < queriesToProcess.length; i++) {
      if (isShuttingDown) {
        console.log("Shutdown detected, aborting scraping...");
        break;
      }
      
      if (isDuringQuietHours()) {
        console.log("Quiet hours started during scraping, aborting...");
        break;
      }
      
      const query = queriesToProcess[i];
      
      let results = [];
      
      if (!await checkBrowserHealth()) {
        await restartBrowser();
      }
      
      results = await fetchListings(browserInstance, query, 1);
      
      if (results.length > 0) {
        successfulQueries++;
        
        let sentCount = 0;
        const listingsToSend = results.slice(0, MAX_MESSAGES_PER_QUERY);
        
        for (const item of listingsToSend) {
          if (isShuttingDown || isDuringQuietHours()) break;
          if (!item.url) continue;
          
          // NORMALIZE URL to avoid duplicate issues
          const normalizedUrl = normalizeUrl(item.url);
          if (!normalizedUrl) continue;
          
          let shouldSend = true;
          
          if (!TEST_MODE) {
            // Check cache first (fast)
            if (recentUrls.has(normalizedUrl)) {
              shouldSend = false;
            }
            
            // Then check database
            if (shouldSend && pool && !poolEnded) {
              try {
                const dbAlreadySent = await hasMessageBeenSent(normalizedUrl);
                if (dbAlreadySent) {
                  recentUrls.add(normalizedUrl);
                  shouldSend = false;
                }
              } catch (error) {
                // Continue to send even if DB check fails
              }
            }
          }
          
          if (shouldSend || TEST_MODE) {
            const msg = `🔍 <b>${query.term}</b>\n📦 <b>${item.title}</b>\n💰 ${item.price}\n📍 ${item.location}\n🔗 ${normalizedUrl}`;
            
            if (TEST_MODE) {
              // Silent test mode - no console output for individual messages
              sentCount++;
              totalSent++;
              await sleep(50);
            } else {
              const sent = await sendToTelegram(msg);
              
              if (sent) {
                // Add to cache and database (silent)
                recentUrls.add(normalizedUrl);
                if (pool && !poolEnded) {
                  try {
                    await markMessageAsSent(normalizedUrl, query.id);
                  } catch (error) {
                    // Silent fail for DB marking
                  }
                }
                sentCount++;
                totalSent++;
                await sleep(300 + Math.random() * 200);
              } else {
                break;
              }
            }
          }
        }
        
        if (sentCount > 0) {
          console.log(`📨 Sent ${sentCount} messages for "${query.term}"`);
        }
      }
      
      if (i < delays.length - 1 && !isShuttingDown && !isDuringQuietHours()) {
        const delayMs = delays[i];
        await sleep(delayMs);
      }
    }
    
    const duration = Math.round((Date.now() - startTime) / 1000);
    console.log(`✅ Scraping completed in ${duration}s - Sent ${totalSent} messages from ${successfulQueries} queries`);
    
  } catch (error) {
    console.error("Error during scraping:", error);
  } finally {
    isScraping = false;
    releaseLock();
  }
}

// Database health check
async function checkDatabaseHealth() {
  if (!pool || poolEnded) return false;
  
  let client;
  try {
    client = await pool.connect();
    await client.query('SELECT 1');
    return true;
  } catch (error) {
    return false;
  } finally {
    if (client) client.release();
  }
}

// Check for deleted queries and clean up sent messages
async function checkForDeletedQueries(currentQueries) {
  if (!pool || poolEnded) return 0;
  
  let client;
  try {
    const currentQueryIds = currentQueries.map(q => q.id);
    
    client = await pool.connect();
    const result = await client.query(
      'SELECT DISTINCT query_id FROM sent_messages'
    );
    
    const sentQueryIds = result.rows.map(row => row.query_id);
    const deletedQueryIds = sentQueryIds.filter(id => !currentQueryIds.includes(id));
    
    for (const queryId of deletedQueryIds) {
      await deleteSentMessagesForQuery(queryId);
    }
    
    return deletedQueryIds.length;
  } catch (error) {
    return 0;
  } finally {
    if (client) client.release();
  }
}

// Resource management for quiet hours
async function manageQuietHoursResources() {
  if (isShuttingDown) return;
  
  if (!await acquireLock()) return;
  
  try {
    const currentlyInQuietHours = isDuringQuietHours();
    
    if (currentlyInQuietHours && !isQuietHours) {
      console.log('💤 Entering quiet hours - preparing to close resources');
      
      isQuietHours = true;
      
      if (isScraping) {
        let waitCount = 0;
        while (isScraping && waitCount < 15) {
          await sleep(1000);
          waitCount++;
          if (waitCount >= 15) {
            break;
          }
        }
      }
      
      if (browserInstance && !isScraping) {
        try {
          await browserInstance.close();
          browserInstance = null;
        } catch (error) {
          // Silent close
        }
      }
      
      if (pool && !poolEnded && !isScraping) {
        try {
          await pool.end();
          poolEnded = true;
        } catch (error) {
          // Silent close
        }
      }
      
      recentUrls.clear();
      rateLimiter.reset();
      
    } else if (!currentlyInQuietHours && isQuietHours) {
      console.log('🌅 Quiet hours ended - reconnecting database');
      isQuietHours = false;
      
      if (!pool || poolEnded) {
        try {
          pool = await createPoolWithRetry();
        } catch (error) {
          console.error('Error reconnecting database:', error);
        }
      }
    }
  } finally {
    releaseLock();
  }
}

// Polling for changes
async function startPollingForChanges() {
  console.log(`🔄 Starting polling for database changes every ${POLLING_INTERVAL_MINUTES} minutes`);
  
  let isPollingActive = true;
  
  const pollingFunction = async () => {
    if (isShuttingDown || !isPollingActive) return;
    
    try {
      await manageQuietHoursResources();
      
      if (isDuringQuietHours()) {
        isPollingActive = false;
        
        const timeUntilEnd = getNextActivationTime() - new Date();
        setTimeout(() => {
          isPollingActive = true;
          pollingFunction();
        }, timeUntilEnd);
        return;
      }
      
      if (!pool || poolEnded) {
        try {
          pool = await createPoolWithRetry();
        } catch (error) {
          return;
        }
      }
      
      const queries = await fetchAllQueriesWithKeywords();
      const currentHash = generateQueryHash(queries);
      
      const deletedCount = await checkForDeletedQueries(queries);
      if (deletedCount > 0) {
        console.log(`🧹 Cleaned up sent messages for ${deletedCount} deleted queries`);
      }
      
      if (lastQueryHash === null) {
        lastQueryHash = currentHash;
      } else if (lastQueryHash !== currentHash) {
        console.log("🔄 Database changes detected!");
        lastQueryHash = currentHash;
        await runScrapingForQueries(queries, "database change");
      }
      
    } catch (error) {
      // Silent error handling for polling
    }
  };
  
  intervals.polling = setInterval(pollingFunction, POLLING_INTERVAL_MINUTES * 60 * 1000);
  await pollingFunction();
}

// Periodic scraping
async function startPeriodicScraping() {
  console.log(`🔄 Starting periodic scraping with 3-5 minute intervals`);
  
  let isScrapingActive = true;
  let currentTimeout = null;
  
  const scheduleNextScrape = () => {
    if (isShuttingDown || !isScrapingActive || currentTimeout) return;
    
    if (isDuringQuietHours()) {
      isScrapingActive = false;
      
      const timeUntilEnd = getNextActivationTime() - new Date();
      currentTimeout = setTimeout(() => {
        isScrapingActive = true;
        currentTimeout = null;
        scheduleNextScrape();
      }, timeUntilEnd);
      return;
    }
    
    const randomInterval = getOptimizedScrapingInterval();
    
    currentTimeout = setTimeout(async () => {
      currentTimeout = null;
      
      if (isShuttingDown || !isScrapingActive) return;
      
      try {
        await manageQuietHoursResources();
        
        if (isDuringQuietHours()) {
          isScrapingActive = false;
          
          const timeUntilEnd = getNextActivationTime() - new Date();
          setTimeout(() => {
            isScrapingActive = true;
            scheduleNextScrape();
          }, timeUntilEnd);
          return;
        }
        
        if (!browserInstance) {
          try {
            browserInstance = await initializeBrowser();
          } catch (error) {
            scheduleNextScrape();
            return;
          }
        }
        
        if (!pool || poolEnded) {
          try {
            pool = await createPoolWithRetry();
          } catch (error) {
            scheduleNextScrape();
            return;
          }
        }
        
        const queries = await fetchAllQueriesWithKeywords();
        if (queries.length > 0 && !isShuttingDown && !isDuringQuietHours()) {
          await runScrapingForQueries(queries, "periodic check");
        }
      } catch (error) {
        // Silent error handling
      }
      
      scheduleNextScrape();
    }, randomInterval);
    
    intervals.periodicScraping = currentTimeout;
  };
  
  scheduleNextScrape();
}

// Browser initialization
async function initializeBrowser() {
  try {
    const browser = await puppeteer.launch({
      headless: "new",
      args: [
        "--no-sandbox",
        "--disable-setuid-sandbox",
        "--disable-dev-shm-usage",
        "--disable-accelerated-2d-canvas",
        "--no-first-run",
        "--no-zygote",
        "--disable-gpu",
        "--disable-web-security",
        "--disable-features=IsolateOrigins,site-per-process",
        "--window-size=1024,768",
        "--disable-blink-features=AutomationControlled",
        "--user-agent=" + getRandomUserAgent(),
        "--memory-pressure-off",
        "--max-old-space-size=128"
      ],
      defaultViewport: null,
      timeout: BROWSER_TIMEOUT,
      ignoreHTTPSErrors: true,
    });
    
    return browser;
  } catch (error) {
    console.error("Failed to initialize browser:", error);
    throw error;
  }
}

async function checkBrowserHealth() {
  if (!browserInstance) return false;
  
  try {
    const pages = await browserInstance.pages();
    return pages.length < 10;
  } catch (error) {
    return false;
  }
}

async function restartBrowser() {
  if (browserInstance) {
    try {
      await browserInstance.close();
    } catch (error) {
      // Silent close
    }
  }
  
  try {
    browserInstance = await initializeBrowser();
    return true;
  } catch (error) {
    browserInstance = null;
    return false;
  }
}

// TEST FUNCTION
async function testScraper() {
  console.log('🧪 Testing scraper with single query...');
  
  const testQuery = {
    id: 1,
    term: "iPhone 13",
    min: 500,
    max: 1200,
    exclude_keywords: ["iPhone 12", "iPhone 11"]
  };
  
  try {
    const browser = await initializeBrowser();
    const results = await fetchListings(browser, testQuery, 1);
    console.log(`Test results: ${results.length} listings found`);
    
    await browser.close();
    return results;
  } catch (error) {
    console.error('Test failed:', error);
    return [];
  }
}

// Health monitors
function startHealthMonitors() {
  const browserHealthInterval = setInterval(async () => {
    if (isShuttingDown) {
      clearInterval(browserHealthInterval);
      return;
    }
    
    if (isDuringQuietHours()) return;
    
    if (!browserInstance) {
      return;
    }
    
    if (!await checkBrowserHealth()) {
      await restartBrowser();
    }
  }, 300000);

  const dbHealthInterval = setInterval(async () => {
    if (isShuttingDown) {
      clearInterval(dbHealthInterval);
      return;
    }
    
    if (isDuringQuietHours()) return;
    
    if (!pool || poolEnded) {
      try {
        pool = await createPoolWithRetry();
      } catch (error) {
        // Silent reconnect
      }
      return;
    }
    
    if (!await checkDatabaseHealth()) {
      try {
        if (pool && !poolEnded) {
          await pool.end().catch(() => {});
          poolEnded = true;
        }
        pool = await createPoolWithRetry();
      } catch (error) {
        // Silent reconnect
      }
    }
  }, 300000);

  intervals.quietHours = setInterval(async () => {
    if (isShuttingDown) {
      clearInterval(intervals.quietHours);
      return;
    }
    
    await manageQuietHoursResources();
  }, 60000);

  intervals.rateLimitReset = setInterval(() => {
    rateLimiter.reset();
  }, 60000);

  const memoryMonitor = setInterval(async () => {
    if (isShuttingDown) {
      clearInterval(memoryMonitor);
      return;
    }
    
    if (isDuringQuietHours()) return;
    
    if (browserInstance && !isScraping) {
      await restartBrowser();
    }
    
    if (recentUrls.getSize() > RECENT_URL_CACHE_SIZE * 1.5) {
      recentUrls.clear();
    }
  }, 30 * 60 * 1000);

  intervals.healthMonitor = browserHealthInterval;
}

// Main function with clean output
async function main() {
  console.log(`🚀 Starting OLX scraper bot - CLEAN OUTPUT VERSION`);
  console.log(`📊 Config: ${QUERIES_PER_CYCLE} queries/cycle, ${MAX_MESSAGES_PER_QUERY} msgs/query`);
  console.log(`🧪 TEST_MODE: ${TEST_MODE}`);
  
  // Clear cache on startup
  recentUrls.clear();
  setQuietHours(0, 0, 4, 0);
  
  const status = getQuietHoursStatus();
  console.log(`💤 Quiet hours: ${status.startTime} - ${status.endTime}`);
  
  global.setQuietHours = setQuietHours;
  global.enableQuietHours = enableQuietHours;
  global.disableQuietHours = disableQuietHours;
  global.getQuietHoursStatus = getQuietHoursStatus;
  global.testScraper = testScraper;
  global.clearAllSentMessages = clearAllSentMessages;
  
  try {
    pool = await createPoolWithRetry();
    await initializePostgresSchema();
    
    if (!isDuringQuietHours()) {
      browserInstance = await initializeBrowser();
    } else {
      isQuietHours = true;
    }

    startHealthMonitors();

    if (!isDuringQuietHours() && pool && !poolEnded && browserInstance) {
      const initialQueries = await fetchAllQueriesWithKeywords();
      if (initialQueries.length) {
        await runScrapingForQueries(initialQueries, "initial run");
      }
    }

    startPollingForChanges();
    startPeriodicScraping();

    console.log("✅ Bot is now running");
    
  } catch (err) {
    console.error("Fatal error during startup:", err);
    process.exit(1);
  }
}

// Graceful shutdown
async function shutdown(signal) {
  if (isShuttingDown) return;
  
  isShuttingDown = true;
  console.log(`\n🛑 Shutting down...`);
  
  Object.values(intervals).forEach(interval => {
    if (interval) {
      if (typeof interval === 'number') {
        clearInterval(interval);
      } else {
        clearTimeout(interval);
      }
    }
  });
  
  if (isScraping) {
    let waitCount = 0;
    while (isScraping && waitCount < 15) {
      await sleep(1000);
      waitCount++;
    }
  }
  
  recentUrls.clear();
  
  if (browserInstance) {
    try {
      await browserInstance.close();
    } catch (error) {
      // Silent close
    }
  }
  
  if (pool && !poolEnded) {
    try {
      await pool.end();
    } catch (error) {
      // Silent close
    }
  }
  
  console.log("Shutdown completed");
  process.exit(0);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

process.on('uncaughtException', (error) => {
  console.error('Uncaught Exception:', error);
});

process.on('unhandledRejection', (reason, promise) => {
  console.error('Unhandled Rejection at:', promise, 'reason:', reason);
});

// Start the bot
main().catch(console.error);