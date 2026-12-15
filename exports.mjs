// Exports use the data and local Leaflet layers currently on screen.
function download(name, blob) {
  const link = document.createElement('a');
  link.href = URL.createObjectURL(blob);
  link.download = 'FireAtlas-' + name.replace(/^FireAtlas-/, '').replace(/[^\p{L}\d._-]+/gu, '-');
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 60000);
}

export function csv(filename, headers, rows) {
  const field = value => {
    if (typeof value === 'number') return Number.isFinite(value) ? String(value) : '';
    if (value == null) return '';
    // Keep imported labels as text even in spreadsheets that evaluate formulas.
    const text = String(value).replace(/^(?=\s*[=+\-@])/, "'");
    return '"' + text.replaceAll('"', '""') + '"';
  };
  const lines = [headers, ...rows].map(row => row.map(field).join(','));
  download(filename + '.csv', new Blob(['\uFEFF', lines.join('\r\n'), '\r\n'], {type:'text/csv;charset=utf-8'}));
}

const font = (size, weight=500) => weight + ' ' + size + 'px "Inter Variable", sans-serif';
const css = key => getComputedStyle(document.documentElement).getPropertyValue('--' + key).trim();
const byId = id => document.getElementById(id);
const rect = element => element.getBoundingClientRect();

function wrap(ctx, text, width) {
  const lines = [];
  let line = '';
  for (const word of (text || '').trim().split(/\s+/)) {
    const next = line ? line + ' ' + word : word;
    if (line && ctx.measureText(next).width > width) {
      lines.push(line);
      line = word;
    } else line = next;
  }
  if (line) lines.push(line);
  return lines;
}

// Lay out the caption separately from the map, preserving the visible extent
// even on phones. Bound the raster dimensions on very large displays.
async function image(filename, width, height, title, subtitle, notes, draw) {
  const canvas = document.createElement('canvas');
  const ctx = canvas.getContext('2d');
  const copy = (text, size, weight, color) => {
    const style = font(size, weight);
    ctx.font = style;
    const lines = (text || '').split('\n').flatMap(line => wrap(ctx, line, width - 48));
    return {
      height: lines.length * (size + 7),
      paint(y) {
        ctx.font = style;
        ctx.fillStyle = css(color);
        lines.forEach((s,i) => ctx.fillText(s, 24, y + size + i*(size+7), width-48));
      }
    };
  };
  const heading = copy(title, 21, 700, 'text');
  const sub = copy(subtitle, 14, 500, 'muted');
  const note = copy(notes, 13, 500, 'muted');
  const top = 56 + heading.height + sub.height;
  const total = top + height + 32 + note.height;
  const dpi = Math.min(2, 4096 / Math.max(width,total));
  canvas.width = Math.ceil(width * dpi);
  canvas.height = Math.ceil(total * dpi);
  ctx.scale(dpi, dpi);
  ctx.fillStyle = css('panel');
  ctx.fillRect(0, 0, width + 1, total + 1);
  ctx.fillStyle = css('accent');
  ctx.fillRect(24,18,16,4);
  ctx.font = font(12,750);
  ctx.fillText('FIREATLAS  /  ROMÂNIA', 48, 25);
  heading.paint(33);
  sub.paint(36 + heading.height);
  ctx.save();
  ctx.translate(0,top);
  draw(ctx);
  ctx.restore();
  note.paint(top + height + 14);
  const blob = await new Promise(resolve => canvas.toBlob(resolve, 'image/png'));
  if (!blob) throw Error('Imaginea nu a putut fi generată.');
  download(filename + '.png', blob);
}

export function saveChart(canvas, title) {
  const {width,height} = rect(canvas);
  if (!width || !height) throw Error('Grafic indisponibil.');
  const scope = canvas.id === 'stat-annual' && byId('stat-mode')?.value === 'annual'
    ? 'Numărul de detecții termice pe an. Golurile marchează rânduri indisponibile.'
    : canvas.closest('.st-card')?.querySelector('.st-sub')?.textContent || '';
  const w = Math.max(420, width);
  const h = height * w / width;
  return image(canvas.id, w + 48, h, title, scope,
    'NASA FIRMS · Detecții termice · Pot exista înregistrări repetate și perioade incomplete.',
    ctx => ctx.drawImage(canvas, 24, 0, w, h));
}

function drawPanel(ctx, panel, letter) {
  const {x,y,width,height} = rect(panel);
  ctx.save();
  ctx.beginPath();
  ctx.rect(x,y,width,height);
  ctx.clip();
  ctx.fillStyle = getComputedStyle(panel).backgroundColor;
  ctx.fillRect(x,y,width,height);
  // Positions include pane transforms, even after panning. Coordinates are CSS
  // pixels, independent of each backing canvas's device pixel ratio.
  const relief = panel.querySelector('.relief');
  const base = panel.querySelector('.leaflet-base-pane canvas');
  const layers = panel.querySelectorAll('.leaflet-overlay-pane canvas');
  if (!relief?.naturalWidth || !base || !layers.length) throw Error('Harta este incompletă.');
  for (const layer of [relief,base,...layers]) {
    const r = rect(layer);
    // At local zooms the relief extends hundreds of thousands of CSS pixels
    // beyond the viewport. Only apply the theme filter to its visible crop.
    const left = Math.max(x,r.x), top = Math.max(y,r.y);
    const w = Math.min(x+width,r.right)-left, h = Math.min(y+height,r.bottom)-top;
    if (w <= 0 || h <= 0) continue;
    const sx = (layer.naturalWidth || layer.width) / r.width;
    const sy = (layer.naturalHeight || layer.height) / r.height;
    const style = getComputedStyle(layer);
    ctx.save();
    ctx.globalAlpha = Number(style.opacity);
    ctx.filter = style.filter;
    ctx.drawImage(layer, (left-r.x)*sx, (top-r.y)*sy, w*sx, h*sy, left, top, w, h);
    ctx.restore();
  }
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  for (const label of panel.querySelectorAll('.county-label,.land-label,.sea-label')) {
    const style = getComputedStyle(label);
    if (!label.getClientRects().length || style.visibility === 'hidden') continue;
    const range = document.createRange();
    range.selectNodeContents(label);
    const r = rect(range);
    if (r.x<x || r.y<y || r.right>x+width || r.bottom>y+height) continue;
    ctx.font = [style.fontStyle,style.fontWeight,style.fontSize,style.fontFamily].join(' ');
    ctx.letterSpacing = style.letterSpacing;
    ctx.globalAlpha = Number(style.opacity);
    if (label.classList.contains('picked')) {
      const box = rect(label);
      ctx.fillStyle = style.backgroundColor;
      ctx.fillRect(box.x,box.y,box.width,box.height);
    }
    ctx.fillStyle = style.color;
    ctx.save();
    ctx.translate(r.x + r.width/2, r.y + r.height/2);
    if (style.rotate?.endsWith('deg')) ctx.rotate(parseFloat(style.rotate) * Math.PI/180);
    ctx.fillText(label.textContent, 0, 0);
    ctx.restore();
  }
  ctx.letterSpacing = '0px';
  ctx.globalAlpha = 1;
  const line = panel.querySelector('.leaflet-control-scale-line');
  const length = line && (rect(line).width || parseFloat(line.style.width));
  if (length) {
    ctx.fillStyle = '#ffffffdf';
    ctx.fillRect(x+10, y+height-42, length+14, 32);
    ctx.fillStyle = '#273549';
    ctx.font = font(11,650);
    ctx.fillText(line.textContent, x+17+length/2, y+height-31);
    ctx.fillRect(x+17, y+height-19, length,2);
    ctx.fillRect(x+17, y+height-24, 2,7);
    ctx.fillRect(x+15+length, y+height-24, 2,7);
  }
  if (letter) {
    const label = document.querySelector('.period-label[data-side="'+letter+'"]')?.textContent || letter;
    ctx.strokeStyle = css('line');
    ctx.strokeRect(x,y,width,height);
    ctx.font = font(13,700);
    const w = Math.min(width-20,ctx.measureText(label).width+24);
    ctx.fillStyle = css('panel');
    ctx.fillRect(x+10,y+10,w,30);
    ctx.fillStyle = css('text');
    ctx.fillText(label,x+10+w/2,y+25,w-16);
  }
  ctx.restore();
}

function drawLegend(ctx, width, legend) {
  const title = legend.querySelector('b')?.textContent || legend.textContent;
  const method = legend.querySelector('.leg-title span')?.textContent;
  const colors = [...legend.querySelectorAll('.ramp i')].map(i=>getComputedStyle(i).backgroundColor);
  const heat = legend.querySelector('.heat-ramp');
  const ticks = [...legend.querySelectorAll('.ticks span')].map(span=>span.textContent);
  ctx.fillStyle = css('text');
  ctx.font = font(14,700);
  ctx.fillText([title,method].filter(Boolean).join(' · '),24,24,width-48);
  const w = width-48;
  if (heat) {
    const ramp = ctx.createLinearGradient(24,0,24+w,0);
    for (const [stop,c] of [[.05,'#ffd467'],[.36,'#ff941f'],[.68,'#ef4118'],[1,'#910d25']]) ramp.addColorStop(stop,c);
    ctx.fillStyle = ramp;
    ctx.fillRect(24,34,w,12);
  }
  colors.forEach((c,i) => {
    ctx.fillStyle = c;
    ctx.fillRect(24+i*w/colors.length,34,w/colors.length,12);
  });
  const ends = [...legend.querySelectorAll('.ends > *')];
  const labels = ticks.length ? ticks : [legend.querySelector('.ends')?.firstChild?.textContent, ...ends.map(s=>s.textContent)];
  ctx.fillStyle = css('text');
  ctx.font = font(12,550);
  const centered = ticks.length === colors.length && colors.length > 0;
  labels.forEach((value,i) => {
    if (!value) return;
    const last = labels.length-1;
    ctx.textAlign = centered ? 'center' : !i ? 'left' : i===last ? 'right' : 'center';
    ctx.fillText(value,24+w*(centered ? (i+.5)/labels.length : i/last),64,w/labels.length-4);
  });
}

export async function mapPNG(title, subtitle, footnote='') {
  const maps = byId('maps');
  const legend = byId('legend');
  const before = location.href;
  const panels = maps.classList.contains('dual') ? [byId('map'),byId('map-b')] : [byId('map')];
  await Promise.all([document.fonts.ready, ...panels.map(panel=>panel.querySelector('.relief').decode())]);
  await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
  if (location.href !== before) throw Error('Selecția s-a schimbat.');
  const r = rect(maps);
  if (!r.width || !r.height) throw Error('Harta nu este vizibilă.');
  const width = Math.max(720,r.width);
  const ratio = width / r.width;
  const height = r.height * ratio;
  const notes = [...legend.querySelectorAll('small')].map(s=>s.textContent);
  if (notes.some(text=>/\bgri\b/i.test(text))) footnote = footnote.replace('Gri fără date.', '');
  const alpha = new URL(before).searchParams.get('alpha');
  if (alpha && document.body.dataset.tab !== 'live') notes.push('Opacitate ' + Math.round(100*alpha) + '%');
  const updated = document.body.dataset.tab === 'live'
    ? window.__RECENT__?.generated : window.__FIRES__?.kpis?.last_update;
  const credits = [byId('attribution').textContent,updated].filter(Boolean).join(' · ');
  const footer = [...notes,footnote].filter(Boolean).join(' · ') + '\n' + credits;
  return image('harta', width, height + 68, title, subtitle, footer, ctx=>{
    ctx.save();
    ctx.scale(ratio,ratio);
    ctx.translate(-r.x,-r.y);
    panels.forEach((panel,i)=>drawPanel(ctx,panel,panels.length===2?'AB'[i]:''));
    ctx.restore();
    ctx.translate(0,height);
    drawLegend(ctx,width,legend);
  });
}
