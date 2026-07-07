/**
 * WHALE-01 — On-Chain Flow Tracker
 * Sources: Moralis (ERC-20 transfers with wallet labels) + CoinGecko (prices).
 * Watches LARGE transfers on top Ethereum tokens and classifies them:
 *   EXCHANGE_INFLOW  → coins moving to CEX  = sell-pressure warning
 *   EXCHANGE_OUTFLOW → coins leaving CEX    = accumulation / self-custody
 *   STABLE_INFLOW    → stables moving to CEX = dry powder arriving (bullish)
 *   WHALE_MOVE       → large wallet-to-wallet repositioning
 * HOLDER sees who owns; WHALE sees who's MOVING.
 */

const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const fetch = require('node-fetch');
const http = require('http');
const cors = require('cors');
const path = require('path');

const PORT = process.env.PORT || 3015;
const GECKO_URL = process.env.GECKO_URL || 'wss://gecko-01-agent-production.up.railway.app/?agent=WHALE-01';
const MORALIS_API_KEY = process.env.MORALIS_API_KEY || '';
const CG_API_KEY = process.env.CG_API_KEY || '';
const CG_TIER = (process.env.CG_TIER || 'demo').toLowerCase();
const CG_BASE = CG_TIER === 'pro' ? 'https://pro-api.coingecko.com/api/v3' : 'https://api.coingecko.com/api/v3';
const CG_KEY_PARAM = CG_TIER === 'pro' ? 'x_cg_pro_api_key' : 'x_cg_demo_api_key';
const MAX_TOKENS = parseInt(process.env.MAX_TOKENS || '8');           // CU budget shared with HOLDER-01
const CYCLE_MS = parseInt(process.env.CYCLE_MS || '2700000');         // 45 min — Moralis free tier friendly
const WHALE_USD = parseFloat(process.env.WHALE_USD || '500000');      // large transfer threshold
const ALERT_USD = parseFloat(process.env.ALERT_USD || '2000000');     // single-transfer alert threshold

const CEX_WORDS = ['binance', 'coinbase', 'okx', 'kraken', 'bybit', 'bitfinex', 'kucoin', 'gate', 'huobi', 'htx', 'crypto.com', 'upbit', 'gemini', 'bitget', 'mexc', 'exchange', 'hot wallet', 'deposit'];
const STABLES = new Set(['USDT', 'USDC', 'DAI', 'USDE', 'USDS', 'PYUSD', 'FDUSD', 'TUSD']);

const state = {
  startTime: Date.now(), geckoConnected: false, cycleCount: 0, alertCount: 0,
  universe: [],       // [{id, symbol, contract, price, decimals?}]
  flows: {},          // symbol → { inflow24h, outflow24h, net24h, moves: [...recent large] }
  seenTx: new Set(),
  errors: [], lastError: null,
};
const fmtB = n => n >= 1e9 ? `$${(n/1e9).toFixed(2)}B` : n >= 1e6 ? `$${(n/1e6).toFixed(1)}M` : `$${Math.round(n/1000)}K`;

function isCex(label) { const l = (label || '').toLowerCase(); return CEX_WORDS.some(w => l.includes(w)); }
function reportError(msg){ if(state.lastError===msg)return; state.lastError=msg;
  state.errors.push({time:new Date().toISOString(),message:msg}); state.errors=state.errors.slice(-12);
  emit('ERROR','whale.error',{message:msg},'HIGH'); }

// ─── Universe: top ETH-native tokens + majors' wrapped/stable flows ───────────
async function buildUniverse() {
  const marketsUrl = `${CG_BASE}/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=100&page=1&${CG_KEY_PARAM}=${CG_API_KEY}`;
  const markets = await (await fetch(marketsUrl, { timeout: 20000 })).json();
  if (!Array.isArray(markets)) throw new Error('CoinGecko markets failed');
  const listUrl = `${CG_BASE}/coins/list?include_platform=true&${CG_KEY_PARAM}=${CG_API_KEY}`;
  const list = await (await fetch(listUrl, { timeout: 30000 })).json();
  const contractOf = {};
  list.forEach(c => { if (c.platforms?.ethereum) contractOf[c.id] = c.platforms.ethereum; });
  state.universe = markets.filter(m => contractOf[m.id])
    .slice(0, MAX_TOKENS)
    .map(m => ({ id: m.id, symbol: (m.symbol||'').toUpperCase(), contract: contractOf[m.id], price: m.current_price }));
  emit('SYS', 'whale.universe', { tracked: state.universe.map(u => u.symbol) });
}

// ─── Transfers via Moralis (labels included in verbose responses) ─────────────
async function fetchTransfers(token) {
  // Bounded queries — unbounded scans on giant tokens (USDT etc.) 500 on Moralis.
  const since = h => new Date(Date.now() - h * 3600000).toISOString();
  const base = `https://deep-index.moralis.io/api/v2.2/erc20/${token.contract}/transfers?chain=eth`;
  const variants = [
    `${base}&limit=50&from_date=${encodeURIComponent(since(6))}`,
    `${base}&limit=50&from_date=${encodeURIComponent(since(2))}`,
    `${base}&limit=25`,
  ];
  let data = null, lastErr = null;
  for (const url of variants) {
    try {
      const res = await fetch(url, { headers: { 'X-API-Key': MORALIS_API_KEY, Accept: 'application/json' }, timeout: 25000 });
      if (!res.ok) { lastErr = new Error(`Moralis ${res.status}`); await new Promise(r => setTimeout(r, 700)); continue; }
      data = await res.json();
      break;
    } catch (e) { lastErr = e; }
  }
  if (!data) throw lastErr || new Error('Moralis transfers failed');
  return (data.result || []).map(t => ({
    hash: t.transaction_hash,
    from: t.from_address, to: t.to_address,
    fromLabel: t.from_address_label || null, toLabel: t.to_address_label || null,
    amount: parseFloat(t.value_decimal ?? (parseFloat(t.value || 0) / Math.pow(10, parseInt(t.token_decimals ?? t.contract_decimals ?? 18)))),
    time: t.block_timestamp,
  }));
}

function classify(t, symbol) {
  const fromCex = isCex(t.fromLabel), toCex = isCex(t.toLabel);
  if (toCex && !fromCex) return STABLES.has(symbol) ? 'STABLE_INFLOW' : 'EXCHANGE_INFLOW';
  if (fromCex && !toCex) return 'EXCHANGE_OUTFLOW';
  if (fromCex && toCex) return 'CEX_INTERNAL';
  return 'WHALE_MOVE';
}

async function cycle() {
  if (!MORALIS_API_KEY) { reportError('MORALIS_API_KEY not set'); return; }
  state.cycleCount++;
  emit('SYS', 'whale.cycle.start', { cycle: state.cycleCount });
  try {
    if (!state.universe.length || state.cycleCount % 8 === 1) await buildUniverse();
    const now = Date.now();
    for (const token of state.universe) {
      try {
        const transfers = await fetchTransfers(token);
        const f = state.flows[token.symbol] || { inflow24h: 0, outflow24h: 0, stableIn24h: 0, moves: [], events: [] };
        for (const t of transfers) {
          if (state.seenTx.has(t.hash)) continue;
          state.seenTx.add(t.hash);
          const usd = t.amount * (token.price || 0);
          if (usd < WHALE_USD) continue;
          const type = classify(t, token.symbol);
          if (type === 'CEX_INTERNAL') continue;   // exchange shuffling, noise
          const ev = { type, symbol: token.symbol, usd, time: t.time,
            fromLabel: t.fromLabel, toLabel: t.toLabel,
            from: t.from.slice(0, 8) + '…', to: t.to.slice(0, 8) + '…', t: now };
          f.events.unshift(ev); f.events = f.events.slice(0, 30);
          if (type === 'EXCHANGE_INFLOW') f.inflow24h += usd;
          if (type === 'STABLE_INFLOW') f.stableIn24h += usd;
          if (type === 'EXCHANGE_OUTFLOW') f.outflow24h += usd;
          emit('FLOW', 'whale.flow', ev);
          if (usd >= ALERT_USD) {
            state.alertCount++;
            const rec = {
              EXCHANGE_INFLOW: 'Coins to exchange — potential sell pressure loading',
              EXCHANGE_OUTFLOW: 'Coins leaving exchange — accumulation / self-custody, supply tightening',
              STABLE_INFLOW: 'Dry powder arriving on exchange — buying power staged',
              WHALE_MOVE: 'Large repositioning — watch for follow-through',
            }[type];
            emit('ALERT', 'whale.alert', { type, asset: token.symbol, usd: fmtB(usd),
              message: `${token.symbol}: ${fmtB(usd)} ${type.replace(/_/g,' ').toLowerCase()} (${t.fromLabel || ev.from} → ${t.toLabel || ev.to})`,
              recommendation: rec }, 'HIGH');
          }
        }
        // 24h decay: simple exponential each cycle so totals approximate rolling 24h
        const decay = Math.exp(-CYCLE_MS / (24 * 3600000));
        f.inflow24h *= decay; f.outflow24h *= decay; f.stableIn24h *= decay;
        f.net24h = f.outflow24h - f.inflow24h;   // positive = net leaving exchanges = bullish
        f.bias = f.net24h > WHALE_USD ? 'ACCUMULATION' : f.net24h < -WHALE_USD ? 'DISTRIBUTION' : 'NEUTRAL';
        f.updated = new Date().toISOString();
        state.flows[token.symbol] = f;
        emit('NET', 'whale.net', { symbol: token.symbol, inflow24h: f.inflow24h, outflow24h: f.outflow24h, stableIn24h: f.stableIn24h, net24h: f.net24h, bias: f.bias });
        await new Promise(r => setTimeout(r, 1500));
      } catch (e) { state.errors.push({ time: new Date().toISOString(), token: token.symbol, message: e.message }); state.errors = state.errors.slice(-12); }
    }
    if (state.seenTx.size > 8000) state.seenTx = new Set([...state.seenTx].slice(-4000));
    emit('SYS', 'whale.cycle.complete', { cycle: state.cycleCount, tokens: state.universe.length, alerts: state.alertCount });
  } catch (err) { reportError(err.message); }
}

// ─── App / Bus / GECKO (standard) ─────────────────────────────────────────────
const app = express(); app.use(cors()); app.use(express.json());
app.use(express.static(path.join(__dirname, '..', 'public')));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
function broadcast(e){const p=JSON.stringify({...e,agentId:'WHALE-01',timestamp:new Date().toISOString()});wss.clients.forEach(c=>{if(c.readyState===WebSocket.OPEN)c.send(p);});}
function emit(type,topic,data,severity='INFO'){broadcast({type,topic,data,severity});console.log(`[${new Date().toISOString()}] [${type}] [${topic}] ${JSON.stringify(data).substring(0,120)}`);}
let geckoWs=null;
function connectGecko(){geckoWs=new WebSocket(GECKO_URL);
  geckoWs.on('open',()=>{state.geckoConnected=true;emit('SYS','whale.gecko.connected',{});});
  geckoWs.on('close',()=>{state.geckoConnected=false;setTimeout(connectGecko,5000);});
  geckoWs.on('error',()=>{});geckoWs.on('message',()=>{});}
connectGecko();
setInterval(()=>{if(geckoWs?.readyState===WebSocket.OPEN){geckoWs.send(JSON.stringify({type:'PING'}));
  const acc=Object.values(state.flows).filter(f=>f.bias==='ACCUMULATION').length;
  const dist=Object.values(state.flows).filter(f=>f.bias==='DISTRIBUTION').length;
  geckoWs.send(JSON.stringify({type:'STATUS',agentId:'WHALE-01',stats:{flows:state.alertCount,net:acc>dist?'ACCUM':dist>acc?'DISTRIB':'NEUTRAL',mode:'active'}}));}},15000);
wss.on('connection',ws=>{
  ws.send(JSON.stringify({type:'SYS',topic:'whale.handshake',agentId:'WHALE-01',timestamp:new Date().toISOString(),
    data:{geckoConnected:state.geckoConnected,moralisConfigured:!!MORALIS_API_KEY,
      universe:state.universe.map(u=>u.symbol),flows:state.flows,
      stats:{uptime:Date.now()-state.startTime,cycles:state.cycleCount,alerts:state.alertCount}}}));
  ws.on('message',raw=>{try{const m=JSON.parse(raw.toString());
    if(m.type==='PING')ws.send(JSON.stringify({type:'PONG',agentId:'WHALE-01'}));
    if(m.type==='SCAN')cycle();}catch(e){}});});
app.get('/health',(_,res)=>res.json({agent:'WHALE-01',status:'LIVE',geckoConnected:state.geckoConnected,moralisConfigured:!!MORALIS_API_KEY,uptime:Date.now()-state.startTime,cycles:state.cycleCount,alerts:state.alertCount,errors:state.errors.slice(-3)}));
app.get('/flows',(_,res)=>res.json({agent:'WHALE-01',timestamp:new Date().toISOString(),flows:state.flows}));
app.post('/scan',(_,res)=>{cycle();res.json({ok:true});});
server.listen(PORT,()=>{
  console.log('\n╔════════════════════════════════════════════════╗');
  console.log('║   WHALE-01 — On-Chain Flow Tracker             ║');
  console.log('║   Exchange flows · whale moves · dry powder    ║');
  console.log('╚════════════════════════════════════════════════╝\n');
  console.log(`  HTTP →  http://localhost:${PORT}`);
  console.log(`  Eye  →  top ${MAX_TOKENS} ETH tokens · every ${CYCLE_MS/60000} min · whale ≥ $${WHALE_USD/1000}K`);
  console.log(`  Moralis → ${MORALIS_API_KEY?'key configured':'⚠ MISSING'}\n`);
  cycle(); setInterval(cycle, CYCLE_MS);
});
process.on('SIGTERM',()=>process.exit(0)); process.on('SIGINT',()=>process.exit(0));
