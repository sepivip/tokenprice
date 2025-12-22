// SOL Price App

// Binance WebSocket for real-time price
const BINANCE_WS_URL = 'wss://stream.binance.com:9443/ws/solusdt@trade';

// CoinGecko for initial price
const API_KEY = 'CG-6CM3isvQQP4nPqrW5iVR6hdC';
const API_BASE = 'https://pro-api.coingecko.com/api/v3';
const COINGECKO_PRICE_URL = `${API_BASE}/simple/price?ids=solana&vs_currencies=usd`;

// Helius RPC for blocks
const HELIUS_RPC_URL = 'https://aloysia-p3gaeo-fast-mainnet.helius-rpc.com';

const headers = {
  'x-cg-pro-api-key': API_KEY
};

const priceEl = document.getElementById('price');
const container = document.querySelector('.container');
const splash = document.getElementById('splash');
const streamTrack = document.getElementById('stream-track');

let livePrice = null;
let previousPrice = null;
let isReady = false;
let lastBlockSlot = null;

// Block queue: { txCount, slot, deltaMs }
let blockQueue = [];
let isProcessing = false;
let isPolling = false;

function formatPrice(price) {
  return price.toLocaleString('en-US', {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2
  });
}

let currentChars = [];

function createDigitSlot(char, index) {
  const slot = document.createElement('span');
  slot.className = 'digit-slot';
  slot.dataset.index = index;
  
  const roll = document.createElement('span');
  roll.className = 'digit-roll';
  
  if (/\d/.test(char)) {
    for (let i = 0; i <= 9; i++) {
      const span = document.createElement('span');
      span.textContent = i;
      roll.appendChild(span);
    }
    roll.style.transform = `translateY(-${parseInt(char) * (100 / 10)}%)`;
  } else {
    const span = document.createElement('span');
    span.textContent = char;
    roll.appendChild(span);
  }
  
  slot.appendChild(roll);
  return slot;
}

function updatePriceDisplay(newPrice) {
  const newChars = newPrice.split('');
  
  if (newChars.length !== currentChars.length) {
    priceEl.innerHTML = '';
    newChars.forEach((char, i) => {
      priceEl.appendChild(createDigitSlot(char, i));
    });
    currentChars = newChars;
    return;
  }
  
  const slots = priceEl.querySelectorAll('.digit-slot');
  newChars.forEach((char, i) => {
    if (char !== currentChars[i]) {
      const roll = slots[i].querySelector('.digit-roll');
      if (/\d/.test(char)) {
        roll.style.transform = `translateY(-${parseInt(char) * (100 / 10)}%)`;
      }
    }
  });
  
  currentChars = newChars;
}

async function fetchInitialPrice() {
  try {
    const res = await fetch(COINGECKO_PRICE_URL, { headers });
    const data = await res.json();
    return data.solana.usd;
  } catch (err) {
    console.error('Failed to fetch initial price:', err);
    return null;
  }
}

function revealUI() {
  if (isReady) return;
  isReady = true;
  splash.classList.add('fade-out');
  setTimeout(() => {
    container.classList.add('ready');
  }, 1300);
}

function connectPriceStream() {
  const ws = new WebSocket(BINANCE_WS_URL);
  
  ws.onmessage = (event) => {
    const trade = JSON.parse(event.data);
    const price = parseFloat(trade.p);
    
    if (previousPrice !== null && price !== previousPrice) {
      priceEl.classList.remove('flash-up', 'flash-down');
      void priceEl.offsetWidth;
      priceEl.classList.add(price > previousPrice ? 'flash-up' : 'flash-down');
      setTimeout(() => priceEl.classList.remove('flash-up', 'flash-down'), 600);
    }
    
    previousPrice = price;
    livePrice = price;
    updatePriceDisplay(formatPrice(price));
    document.title = `$${formatPrice(price)} · SOL`;
  };
  
  ws.onclose = () => setTimeout(connectPriceStream, 1000);
  ws.onerror = () => ws.close();
}

// Batch fetch block info (tx count + blockTime)
async function fetchBlockInfo(slots) {
  if (slots.length === 0) return [];
  
  try {
    const requests = slots.map((slot, i) => ({
      jsonrpc: '2.0',
      id: i,
      method: 'getBlock',
      params: [slot, { 
        encoding: 'json',
        transactionDetails: 'signatures',
        rewards: false,
        maxSupportedTransactionVersion: 0
      }]
    }));
    
    const res = await fetch(HELIUS_RPC_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(requests)
    });
    
    // Check for rate limit
    if (res.status === 429) {
      console.error('RATE LIMITED: fetchBlockInfo returned 429');
      return slots.map(() => ({ txCount: 0, blockTime: null }));
    }
    
    const data = await res.json();
    
    // Check for rate limit error in response
    if (data.error && data.error.code === 429) {
      console.error('RATE LIMITED: fetchBlockInfo error in response', data.error);
    }
    
    // Sort by id to maintain order
    const sorted = Array.isArray(data) ? data.sort((a, b) => a.id - b.id) : [data];
    
    return sorted.map(d => ({
      txCount: d.result?.signatures?.length || 0,
      blockTime: d.result?.blockTime || null
    }));
  } catch (e) {
    console.error('fetchBlockInfo error:', e);
    return slots.map(() => ({ txCount: 0, blockTime: null }));
  }
}

// Add a stream block
function addStreamBlock(txCount) {
  const block = document.createElement('div');
  block.className = 'stream-block';
  
  // Normalize tx count with sqrt scale for better low-end granularity
  const tx = txCount || 500;
  const linear = Math.min(Math.max(tx / 4000, 0), 1);
  const normalized = Math.sqrt(linear); // sqrt spreads out lower values
  
  // Opacity: 0.15 - 0.65 (muted brightness for larger blocks)
  const opacity = 0.15 + normalized * 0.5;
  block.style.setProperty('--block-opacity', opacity);
  
  // Size: 3.5px - 12.5px (25% smaller)
  const size = 3.5 + normalized * 9;
  block.style.setProperty('--block-size', `${size}px`);
  
  streamTrack.appendChild(block);
  setTimeout(() => block.remove(), 8500);
}

// Process queue with real slot-based timing
async function processQueue() {
  if (isProcessing) return;
  isProcessing = true;
  
  while (true) {
    if (blockQueue.length > 0) {
      const block = blockQueue.shift();
      
      // Wait the delta BEFORE adding the block (time since previous block)
      if (block.deltaMs > 0) {
        await new Promise(resolve => setTimeout(resolve, block.deltaMs));
      }
      
      addStreamBlock(block.txCount);
    } else {
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  }
}

// Poll for new blocks
async function pollForNewBlocks() {
  if (isPolling) return;
  isPolling = true;
  
  try {
    const slotRes = await fetch(HELIUS_RPC_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'getSlot',
        params: [{ commitment: 'finalized' }]
      })
    });
    
    if (slotRes.status === 429) {
      console.error('RATE LIMITED: getSlot returned 429');
      return;
    }
    
    const slotData = await slotRes.json();
    
    if (slotData.error) {
      console.error('RPC ERROR: getSlot', slotData.error);
      return;
    }
    const targetSlot = slotData.result - 10;
    
    if (lastBlockSlot === null) {
      lastBlockSlot = targetSlot;
      return;
    }
    
    if (targetSlot <= lastBlockSlot) return;
    
    const blocksRes = await fetch(HELIUS_RPC_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 2,
        method: 'getBlocks',
        params: [lastBlockSlot + 1, targetSlot, { commitment: 'finalized' }]
      })
    });
    
    if (blocksRes.status === 429) {
      console.error('RATE LIMITED: getBlocks returned 429');
      return;
    }
    
    const blocksData = await blocksRes.json();
    
    if (blocksData.error) {
      console.error('RPC ERROR: getBlocks', blocksData.error);
      return;
    }
    
    const newBlockSlots = blocksData.result || [];
    
    if (newBlockSlots.length === 0) {
      lastBlockSlot = targetSlot;
      return;
    }
    
    // Batch fetch block info (txCount + blockTime)
    const blockInfos = await fetchBlockInfo(newBlockSlots);
    
    // Process blocks with real blockTime deltas (second-level)
    let prevBlockTime = null;
    
    for (let i = 0; i < newBlockSlots.length; i++) {
      const slot = newBlockSlots[i];
      const { txCount, blockTime } = blockInfos[i];
      
      // Calculate delta from blockTime (seconds → ms)
      let deltaMs = 0;
      if (prevBlockTime !== null && blockTime !== null) {
        deltaMs = (blockTime - prevBlockTime) * 1000;
      }
      
      if (txCount > 0) {
        blockQueue.push({
          txCount,
          slot,
          deltaMs
        });
      }
      
      if (blockTime !== null) prevBlockTime = blockTime;
      lastBlockSlot = slot;
    }
  } catch (err) {
    console.error('Poll error:', err);
  } finally {
    isPolling = false;
  }
}

// Fetch initial blocks
async function fetchInitialBlocks() {
  try {
    const slotRes = await fetch(HELIUS_RPC_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'getSlot',
        params: [{ commitment: 'finalized' }]
      })
    });
    const slotData = await slotRes.json();
    const currentSlot = slotData.result;
    
    const blocksRes = await fetch(HELIUS_RPC_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 2,
        method: 'getBlocks',
        params: [currentSlot - 20, currentSlot - 10, { commitment: 'finalized' }]
      })
    });
    const blocksData = await blocksRes.json();
    const blockSlots = (blocksData.result || []).slice(-10);
    
    if (blockSlots.length > 0) {
      lastBlockSlot = blockSlots[blockSlots.length - 1];
      
      // Batch fetch block info (txCount + blockTime)
      const blockInfos = await fetchBlockInfo(blockSlots);
      
      let prevBlockTime = null;
      
      for (let i = 0; i < blockSlots.length; i++) {
        const slot = blockSlots[i];
        const { txCount, blockTime } = blockInfos[i];
        
        // Calculate delta from blockTime (seconds → ms)
        let deltaMs = 0;
        if (prevBlockTime !== null && blockTime !== null) {
          deltaMs = (blockTime - prevBlockTime) * 1000;
        }
        
        if (txCount > 0) {
          blockQueue.push({
            txCount,
            slot,
            deltaMs
          });
        }
        
        if (blockTime !== null) prevBlockTime = blockTime;
      }
    }
  } catch (err) {
    console.error('Initial blocks error:', err);
  }
}

// Chart functionality
const COINGECKO_CHART_URL = `${API_BASE}/coins/solana/market_chart?vs_currency=usd&days=1`;
let chart = null;
let historicalData = [];
let showingChart = true; // Chart is default view

async function fetchHistoricalData() {
  try {
    const res = await fetch(COINGECKO_CHART_URL, { headers });
    const data = await res.json();
    historicalData = data.prices || [];
    return historicalData;
  } catch (err) {
    console.error('Failed to fetch chart data:', err);
    return [];
  }
}

function initChart() {
  const ctx = document.getElementById('chart').getContext('2d');
  
  const prices = historicalData.map(p => p[1]);
  const labels = historicalData.map(p => {
    const d = new Date(p[0]);
    return d.getHours() + ':' + String(d.getMinutes()).padStart(2, '0');
  });
  
  // Create gradient fill
  const gradient = ctx.createLinearGradient(0, 0, 0, 160);
  gradient.addColorStop(0, 'rgba(255, 255, 255, 0.15)');
  gradient.addColorStop(1, 'rgba(255, 255, 255, 0)');
  
  chart = new Chart(ctx, {
    type: 'line',
    data: {
      labels,
      datasets: [{
        data: prices,
        borderColor: 'rgba(255, 255, 255, 0.4)',
        borderWidth: 1.5,
        fill: true,
        backgroundColor: gradient,
        tension: 0.4,
        pointRadius: 0,
        pointHoverRadius: 0
      }]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: false },
        tooltip: { enabled: false }
      },
      scales: {
        x: { display: false },
        y: { 
          display: false,
          beginAtZero: false
        }
      },
      elements: {
        line: {
          capBezierPoints: true
        }
      },
      animation: {
        duration: 800,
        easing: 'easeOutQuart',
        onComplete: positionLiveIndicator
      }
    }
  });
}

function positionLiveIndicator() {
  if (!chart) return;
  
  const meta = chart.getDatasetMeta(0);
  const lastPoint = meta.data[meta.data.length - 1];
  
  if (lastPoint) {
    const indicator = document.getElementById('live-indicator');
    const chartContainer = document.getElementById('chart-container');
    const containerHeight = chartContainer.offsetHeight;
    
    // Position at the Y coordinate of the last data point
    indicator.style.top = `${lastPoint.y}px`;
    indicator.style.transform = 'translateY(-50%)';
  }
}

function shatterBlocks() {
  const blocks = streamTrack.querySelectorAll('.stream-block');
  const blockArray = Array.from(blocks);
  
  // Sort by position (right to left) for cascading effect
  blockArray.sort((a, b) => {
    const aRect = a.getBoundingClientRect();
    const bRect = b.getBoundingClientRect();
    return bRect.left - aRect.left;
  });
  
  blockArray.forEach((block, i) => {
    // Gentle, floaty shatter directions
    const x = (Math.random() - 0.5) * 60;
    const y = -20 - Math.random() * 40; // Float upward
    
    block.style.setProperty('--shatter-x', `${x}px`);
    block.style.setProperty('--shatter-y', `${y}px`);
    block.style.animationDelay = `${i * 40}ms`;
    block.classList.add('shatter');
  });
  
  // Clear after animation
  setTimeout(() => {
    streamTrack.innerHTML = '';
  }, 1200);
}

async function toggleView() {
  const blockStream = document.getElementById('block-stream');
  const chartContainer = document.getElementById('chart-container');
  const toggleBtn = document.getElementById('toggle-btn');
  
  if (!showingChart) {
    // Switch to chart - graceful transition
    shatterBlocks();
    
    // Load chart data while animating
    if (!chart) {
      fetchHistoricalData().then(() => initChart());
    }
    
    setTimeout(() => {
      blockStream.classList.add('hidden');
    }, 600);
    
    setTimeout(() => {
      chartContainer.classList.add('visible');
      toggleBtn.textContent = 'show blocks';
    }, 700);
    
    showingChart = true;
  } else {
    // Switch to blocks - smooth fade
    chartContainer.classList.remove('visible');
    
    setTimeout(() => {
      blockStream.classList.remove('hidden');
      toggleBtn.textContent = 'show chart';
    }, 500);
    
    showingChart = false;
  }
}

async function init() {
  const initialPrice = await fetchInitialPrice();
  
  if (initialPrice !== null) {
    livePrice = initialPrice;
    previousPrice = initialPrice;
    updatePriceDisplay(formatPrice(initialPrice));
    document.title = `$${formatPrice(initialPrice)} · SOL`;
  }
  
  // Set initial state: chart visible, blocks hidden
  document.getElementById('block-stream').classList.add('hidden');
  document.getElementById('chart-container').classList.add('visible');
  document.getElementById('toggle-btn').textContent = 'show blocks';
  
  // Load chart data
  await fetchHistoricalData();
  initChart();
  
  // Reveal UI
  revealUI();
  connectPriceStream();
  processQueue();
  
  // Load blocks in background (ready for when user switches)
  fetchInitialBlocks().then(() => {
    setInterval(pollForNewBlocks, 500);
  });
  
  // Toggle button
  document.getElementById('toggle-btn').addEventListener('click', toggleView);
}

init();
