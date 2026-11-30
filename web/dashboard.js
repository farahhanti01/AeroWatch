const byId = id => document.getElementById(id);
const number = new Intl.NumberFormat('fr-FR', { maximumFractionDigits: 4 });
const display = (value, unit = '') => value == null
    ? 'Indisponible'
    : number.format(value) + unit;
const clock = value => value == null
    ? 'Indisponible'
    : new Date(value * 1000).toISOString().slice(11, 19) + ' UTC';

async function start() {
    const response = await fetch('../data/delta/exports/dashboard.json', { cache: 'no-store' });
    if (!response.ok) throw new Error('Export introuvable. Lance le script export_dashboard.py.');
    const data = await response.json();

    byId('date').textContent = 'Observations du ' + data.day + ' (UTC)';
    byId('aircraft-count').textContent = display(data.summary.aircraft);
    byId('position-count').textContent = display(data.summary.positions);
    byId('latest').textContent = clock(data.summary.latest);

    const mapElement = byId('map');
    const map = window.L ? L.map(mapElement, { scrollWheelZoom: false }).setView([32, -7], 5) : null;
    const markers = map && L.layerGroup().addTo(map);
    if (map) {
        const tiles = L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
            attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>',
            maxZoom: 19
        }).addTo(map);
        tiles.on('tileerror', () => {
            if (mapElement.querySelector('.map-note')) return;
            const note = document.createElement('p');
            note.className = 'map-note';
            note.textContent = 'Fond de carte indisponible.';
            mapElement.append(note);
        });
    } else {
        mapElement.textContent = 'La carte nécessite une connexion Internet.';
    }

    let selected = null;
    const hasPosition = row => Number.isFinite(row.latitude) && Number.isFinite(row.longitude)
        && Math.abs(row.latitude) <= 90 && Math.abs(row.longitude) <= 180;
    function filtered() {
        const term = byId('search').value.trim().toLowerCase();
        return data.aircraft.filter(row =>
            row.icao24.toLowerCase().includes(term)
            || (row.callsign || '').toLowerCase().includes(term));
    }
    function recenter() {
        const points = filtered().filter(hasPosition).map(row => [row.latitude, row.longitude]);
        if (map && points.length) map.fitBounds(points, { padding: [35, 35], maxZoom: 7 });
    }
    function select(row, center = false) {
        selected = row;
        renderAircraft();
        if (center && map && hasPosition(row)) {
            map.setView([row.latitude, row.longitude], Math.max(map.getZoom(), 7));
        }
    }
    function renderAircraft() {
        const list = byId('aircraft');
        const details = byId('details');
        list.replaceChildren();
        details.replaceChildren();
        markers?.clearLayers();
        const rows = filtered();
        if (selected && !rows.includes(selected)) selected = null;
        for (const row of rows) {
            const label = row.callsign || row.icao24;
            if (map && hasPosition(row)) {
                L.marker([row.latitude, row.longitude], {
                    title: label,
                    icon: L.divIcon({
                        className: row === selected ? 'pin selected' : 'pin',
                        html: '✈',
                        iconSize: [28, 28]
                    })
                }).addTo(markers).on('click', () => select(row));
            }
            const button = document.createElement('button');
            button.type = 'button';
            button.className = 'flight';
            button.textContent = label + ' · ' + row.icao24 + ' · ' + display(row.vitesse_m_s, ' m/s');
            button.addEventListener('click', () => select(row, true));
            list.append(button);
        }
        list.hidden = Boolean(selected);
        if (!rows.length) list.textContent = 'Aucun appareil trouvé.';
        if (!selected) return;

        const title = document.createElement('h3');
        title.textContent = selected.callsign || selected.icao24;
        const fields = document.createElement('dl');
        for (const [label, value] of [
            ['ICAO24', selected.icao24],
            ['Relevé', clock(selected.position_time)],
            ['Latitude', display(selected.latitude, '°')],
            ['Longitude', display(selected.longitude, '°')],
            ['Altitude barométrique', display(selected.altitude_m, ' m')],
            ['Vitesse au sol', display(selected.vitesse_m_s, ' m/s')]
        ]) {
            const item = document.createElement('div');
            const term = document.createElement('dt');
            const detail = document.createElement('dd');
            term.textContent = label;
            detail.textContent = value;
            item.append(term, detail);
            fields.append(item);
        }
        const back = document.createElement('button');
        back.type = 'button';
        back.textContent = 'Retour à la liste';
        back.addEventListener('click', () => { select(null); byId('search').focus(); });
        details.append(title, fields, back);
    }

    byId('search').addEventListener('input', renderAircraft);
    byId('recenter').disabled = !map;
    byId('recenter').addEventListener('click', recenter);
    renderAircraft();
    recenter();

    const chart = byId('hourly');
    const max = Math.max(1, ...data.hourly.map(row => row.nb_appareils_distincts));
    for (const row of data.hourly) {
        const line = document.createElement('div');
        line.className = 'hour';
        const hour = document.createElement('span');
        const bar = document.createElement('i');
        const label = document.createElement('b');
        hour.textContent = row.heure_utc.slice(11, 16);
        bar.style.width = (100 * row.nb_appareils_distincts / max) + '%';
        bar.setAttribute('aria-hidden', 'true');
        label.textContent = display(row.nb_appareils_distincts);
        line.append(hour, bar, label);
        chart.append(line);
    }
    if (!data.hourly.length) chart.textContent = 'Aucune observation pour cette journée.';
    byId('status').textContent = '';
}

start().catch(error => { byId('status').textContent = error.message; });
