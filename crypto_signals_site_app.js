let allCoins = [];

function formatPrice(num) {
  if (!num && num !== 0) return '--';
  if (num >= 1000) return '$' + num.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  if (num >= 1) return '$' + num.toFixed(4);
  return '$' + num.toPrecision(4);
}

function getQuickSignals(coin) {
  const chg = coin.price_change_percentage_24h || 0;
  const high = coin.high_24h || coin.current_price;
  const low = coin.low_24h || coin.current_price;
  const rangePos = high !== low ? (coin.current_price - low) / (high - low) : 0.5;

  let intraday = { label: 'NEUTRAL', cls: 'neutral' };
  let swing = { label: 'HOLD / WAIT', cls: 'neutral' };
  let dir = 0;

  if (chg > 2.5 && rangePos > 0.65) {
    intraday = { label: 'STRONG BUY', cls: 'buy' };
    dir = 1;
  } else if (chg > 0.5) {
    intraday = { label: 'BUY', cls: 'buy' };
    dir = 1;
  } else if (chg < -2.5 && rangePos < 0.35) {
    intraday = { label: 'STRONG SELL', cls: 'sell' };
    dir = -1;
  } else if (chg < -0.5) {
    intraday = { label: 'SELL', cls: 'sell' };
    dir = -1;
  }

  if (chg > 5) swing = { label: 'BULLISH TREND', cls: 'buy' };
  else if (chg < -5) swing = { label: 'BEARISH TREND', cls: 'sell' };

  const p = coin.current_price;
  const tp = dir >= 0 ? p * 1.035 : p * 0.965;
  const sl = dir >= 0 ? p * 0.982 : p * 1.018;

  return { intraday, swing, entry: p, tp, sl };
}

async function loadMarket() {
  const status = document.getElementById('statusText');
  try {
    status.textContent = 'Updating live market prices...';
    const res = await fetch('https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=250&page=1&sparkline=false');
    if (!res.ok) throw new Error('Rate limit hit');
    allCoins = await res.json();
    renderTable();
    const now = new Date().toLocaleTimeString();
    status.textContent = `Live • Tracking Top ${allCoins.length} Market Coins • Updated ${now} (Click any coin for RSI/EMA setup)`;
  } catch (err) {
    status.textContent = 'API busy — retrying automatically in 30s...';
  }
}

function renderTable() {
  const query = document.getElementById('searchInput').value.toLowerCase();
  const filter = document.getElementById('signalFilter').value;
  const tbody = document.getElementById('marketBody');

  const filtered = allCoins.filter(c => {
    const matchesText = c.name.toLowerCase().includes(query) || c.symbol.toLowerCase().includes(query);
    if (!matchesText) return false;
    const sig = getQuickSignals(c);
    if (filter === 'BUY') return sig.intraday.cls === 'buy';
    if (filter === 'SELL') return sig.intraday.cls === 'sell';
    return true;
  });

  if (filtered.length === 0) {
    tbody.innerHTML = '<tr><td colspan="8" class="loading-cell">No matching coins found.</td></tr>';
    return;
  }

  tbody.innerHTML = filtered.map(c => {
    const sig = getQuickSignals(c);
    const chg = c.price_change_percentage_24h || 0;
    const chgCls = chg >= 0 ? 'pos' : 'neg';
    return `
      <tr onclick="analyzeCoin('${c.symbol.toUpperCase()}', '${c.name.replace(/'/g, '')}', ${c.current_price})">
        <td>${c.market_cap_rank || '-'}</td>
        <td>
          <div class="coin-cell">
            <img src="${c.image}" alt="${c.symbol}" loading="lazy" />
            <span>${c.name}</span>
            <span class="symbol">${c.symbol}</span>
          </div>
        </td>
        <td><strong>${formatPrice(c.current_price)}</strong></td>
        <td class="${chgCls}">${chg >= 0 ? '+' : ''}${chg.toFixed(2)}%</td>
        <td><span class="badge ${sig.intraday.cls}">${sig.intraday.label}</span></td>
        <td><span class="badge ${sig.swing.cls}">${sig.swing.label}</span></td>
        <td>${formatPrice(sig.entry)}</td>
        <td><span class="pos">${formatPrice(sig.tp)}</span> / <span class="neg">${formatPrice(sig.sl)}</span></td>
      </tr>
    `;
  }).join('');
}

function calcEMA(closes, period) {
  const k = 2 / (period + 1);
  let ema = closes[0];
  for (let i = 1; i < closes.length; i++) ema = closes[i] * k + ema * (1 - k);
  return ema;
}

function calcRSI(closes, period = 14) {
  let gains = 0, losses = 0;
  for (let i = closes.length - period; i < closes.length; i++) {
    const diff = closes[i] - closes[i - 1];
    if (diff >= 0) gains += diff;
    else losses -= diff;
  }
  if (losses === 0) return 100;
  const rs = (gains / period) / (losses / period);
  return 100 - (100 / (1 + rs));
}

async function fetchTimeframeSetup(symbol, interval, label, tpMult, slMult) {
  try {
    const res = await fetch(`https://data-api.binance.vision/api/v3/klines?symbol=${symbol}USDT&interval=${interval}&limit=50`);
    if (!res.ok) throw new Error('Pair not on Binance');
    const klines = await res.json();
    const closes = klines.map(k => parseFloat(k[4]));
    const highs = klines.map(k => parseFloat(k[2]));
    const lows = klines.map(k => parseFloat(k[3]));

    const last = closes[closes.length - 1];
    const ema9 = calcEMA(closes.slice(-20), 9);
    const ema21 = calcEMA(closes.slice(-30), 21);
    const rsi = calcRSI(closes, 14);

    let avgRange = 0;
    for (let i = klines.length - 14; i < klines.length; i++) avgRange += (highs[i] - lows[i]);
    avgRange /= 14;

    let action = 'NEUTRAL / WAIT';
    let cls = 'neutral';
    let isBuy = true;

    if (ema9 > ema21 && rsi < 70) {
      action = rsi > 55 ? 'STRONG BUY' : 'BUY';
      cls = 'buy';
      isBuy = true;
    } else if (ema9 < ema21 && rsi > 30) {
      action = rsi < 45 ? 'STRONG SELL' : 'SELL';
      cls = 'sell';
      isBuy = false;
    } else if (rsi <= 30) {
      action = 'OVERSOLD BUY';
      cls = 'buy';
      isBuy = true;
    } else if (rsi >= 70) {
      action = 'OVERBOUGHT SELL';
      cls = 'sell';
      isBuy = false;
    }

    const tp1 = isBuy ? last + avgRange * tpMult : last - avgRange * tpMult;
    const tp2 = isBuy ? last + avgRange * (tpMult * 1.8) : last - avgRange * (tpMult * 1.8);
    const sl = isBuy ? last - avgRange * slMult : last + avgRange * slMult;

    return `
      <div class="setup-card">
        <h3><span>${label} (${interval})</span> <span class="badge ${cls}">${action}</span></h3>
        <div class="levels">
          <div class="level-box"><span>Entry Zone</span><strong>${formatPrice(last)}</strong></div>
          <div class="level-box"><span>RSI (14) / Trend</span><strong>${rsi.toFixed(1)} (${ema9 > ema21 ? 'Bullish' : 'Bearish'})</strong></div>
          <div class="level-box"><span>Take Profit 1 (TP1)</span><strong class="pos">${formatPrice(tp1)}</strong></div>
          <div class="level-box"><span>Take Profit 2 (TP2)</span><strong class="pos">${formatPrice(tp2)}</strong></div>
          <div class="level-box full-span"><span>Stop Loss (SL)</span><strong class="neg">${formatPrice(sl)}</strong></div>
        </div>
      </div>
    `;
  } catch (e) {
    return `
      <div class="setup-card">
        <h3><span>${label} (${interval})</span> <span class="badge neutral">ESTIMATED</span></h3>
        <p class="setup-note">Live candlestick stream unavailable for ${symbol}/USDT on public spot feed. Refer to table levels above.</p>
      </div>
    `;
  }
}

async function analyzeCoin(symbol, name, fallbackPrice) {
  window.scrollTo({ top: 0, behavior: 'smooth' });
  document.getElementById('selectedCoinTitle').textContent = `${name} (${symbol}/USDT) — Live Signal Breakdown`;
  document.getElementById('selectedCoinPrice').textContent = formatPrice(fallbackPrice);
  document.getElementById('setupGrid').innerHTML = '<div class="setup-card">Calculating live RSI, EMA, TP & SL levels...</div>';

  const [intradayHTML, swingHTML] = await Promise.all([
    fetchTimeframeSetup(symbol, '15m', 'Intraday Setup', 1.5, 1.0),
    fetchTimeframeSetup(symbol, '4h', 'Swing Setup', 2.5, 1.5)
  ]);

  document.getElementById('setupGrid').innerHTML = intradayHTML + swingHTML;
}

document.getElementById('searchInput').addEventListener('input', renderTable);
document.getElementById('signalFilter').addEventListener('change', renderTable);
document.getElementById('refreshBtn').addEventListener('click', loadMarket);

loadMarket();
analyzeCoin('BTC', 'Bitcoin', 0);
setInterval(loadMarket, 60000);
