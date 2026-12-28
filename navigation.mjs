import {icon} from './icons.mjs';

const sections = [
  ['map', 'map', 'Hartă', './?tab=map'],
  ['charts', 'chart-no-axes-combined', 'Analize', './?tab=charts'],
  ['calendar', 'calendar', 'Calendar', 'calendar.html'],
  ['events', 'flame', 'Evenimente', 'events.html'],
  ['land', 'layers', 'Terenuri', 'land.html'],
  ['live', 'radar', 'Detecții recente', './?tab=live']
];

export function navigation(active, dashboard = false) {
  const logo = '<img src="flame.svg" width="32" height="38" alt=""><span>Fire<span>Atlas</span></span><i>România</i>';
  const home = 'class="brand" aria-label="FireAtlas România · Pagina principală"';
  const brand = dashboard ? `<button ${home} data-a="home">${logo}</button>`
                          : `<a ${home} href="./?tab=map">${logo}</a>`;
  const links = sections.map(([id, symbol, label, href]) => {
    const attrs = 'class="navlink"' + (active === id ? ' aria-current="page"' : '');
    const content = icon(symbol) + '<span>' + label + '</span>';
    return dashboard && href.startsWith('./?')
      ? `<button ${attrs} data-a="tab:${id}">${content}</button>`
      : `<a ${attrs} href="${href}">${content}</a>`;
  });
  return brand + '<nav aria-label="Secțiuni">' + links.join('') + '</nav>';
}

const header = document.querySelector('#header[data-section]');
if (header) header.insertAdjacentHTML('afterbegin', navigation(header.dataset.section));
