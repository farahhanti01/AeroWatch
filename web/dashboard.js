const byId = id => document.getElementById(id);
const number = new Intl.NumberFormat('fr-FR', { maximumFractionDigits: 4 });
const display = (value, unit = '') => value == null
    ? 'Indisponible'
    : number.format(value) + unit;
const clock = value => value == null
    ? 'Indisponible'
    : new Date(value * 1000).toISOString().slice(11, 19) + ' UTC';

const MAX_GAP_SECONDS = 15 * 60;
function splitTrack(points) {
    const segments = [];
    let segment = [];
    for (const point of points) {
        const previous = segment[segment.length - 1];
        if (previous && point.position_time - previous.position_time > MAX_GAP_SECONDS) {
            segments.push(segment);
            segment = [];
        }
        segment.push(point);
    }
    if (segment.length) segments.push(segment);
    return segments.filter(segment => segment.length > 1);
}

async function start() {
    const liveMode = byId('show-live');
    const liveStatus = byId('live-status');
    const status = byId('status');
    let data;
    try {
        const response = await fetch('../data/delta/exports/dashboard.json', { cache: 'no-store' });
        if (!response.ok) throw new Error('Instantané Airflow indisponible.');
        data = await response.json();
    } catch {
        data = { aircraft: [], hourly: [] };
        liveMode.checked = true;
        status.textContent = 'Les indicateurs historiques seront disponibles après un export Airflow.';
    }

    if (data.summary) {
        byId('date').textContent = 'Indicateurs du ' + data.day + ' (UTC)';
        byId('aircraft-count').textContent = display(data.summary.aircraft);
        byId('position-count').textContent = display(data.summary.positions);
        byId('latest').textContent = clock(data.summary.latest);
        const segment = data.segment_atypique;
        byId('atypical-segment').textContent = segment
            ? `Appareil ${segment.icao24} · Fin à ${segment.fin_utc} UTC · Score ${display(segment.score_atypicite)}`
            : 'Aucun segment noté pour cette journée.';
        status.textContent = '';
    }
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

    const tracks = map && L.layerGroup().addTo(map);
    const palette = ['#047e70', '#a73a06', '#684ac7', '#1e63b7', '#a12863', '#637d00'];
    const colors = new Map();
    let liveAircraft = [];
    let lastPublication = null;
    function colorFor(icao24) {
        if (!colors.has(icao24)) {
            const index = colors.size;
            colors.set(icao24, palette[index] ?? `hsl(${Math.round(index * 137.508) % 360} 72% 37%)`);
        }
        return colors.get(icao24);
    }
    function showTracks() {
        return !liveMode.checked && byId('show-tracks').checked;
    }
    let selected = null;
    const hasPosition = row => Number.isFinite(row.latitude) && Number.isFinite(row.longitude)
        && Math.abs(row.latitude) <= 90 && Math.abs(row.longitude) <= 180;
    function filtered() {
        const term = byId('search').value.trim().toLowerCase();
        const aircraft = liveMode.checked ? liveAircraft : data.aircraft;
        return aircraft.filter(row =>
            row.icao24.toLowerCase().includes(term)
            || (row.callsign || '').toLowerCase().includes(term));
    }
    function recenter() {
        const points = filtered().filter(hasPosition).map(row => [row.latitude, row.longitude]);
        if (showTracks()) {
            for (const row of filtered()) {
                for (const part of splitTrack((row.track || []).filter(hasPosition))) {
                    points.push(...part.map(point => [point.latitude, point.longitude]));
                }
            }
        }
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
        tracks?.clearLayers();
        const rows = filtered();
        if (selected && !rows.includes(selected)) selected = null;
        let visibleTracks = 0;
        for (const row of rows) {
            const label = row.callsign || row.icao24;
            const color = colorFor(row.icao24);
            const segments = splitTrack((row.track || []).filter(hasPosition));
            if (segments.length) visibleTracks++;
            if (map && showTracks()) {
                for (const segment of segments) {
                    const tooltip = document.createElement('span');
                    tooltip.textContent = label;
                    L.polyline(segment.map(point => [point.latitude, point.longitude]), {
                        color, weight: row === selected ? 5 : 3,
                        opacity: selected && row !== selected ? 0.25 : 0.9
                    }).addTo(tracks).bindTooltip(tooltip).on('click', () => select(row));
                }
            }
            if (map && hasPosition(row)) {
                L.marker([row.latitude, row.longitude], {
                    title: label,
                    icon: L.divIcon({
                        className: row === selected ? 'pin selected' : 'pin',
                        html: '✈',
                        iconSize: [28, 28]
                    })
                }).addTo(markers).on('click', () => select(row)).getElement().style.setProperty('--track-color', color);
            }
            const button = document.createElement('button');
            button.type = 'button';
            button.className = 'flight';
            button.style.setProperty('--track-color', color);
            button.setAttribute('aria-current', String(row === selected));
            const swatch = document.createElement('i');
            swatch.className = 'swatch';
            const name = document.createElement('strong');
            name.textContent = label;
            const id = document.createElement('small');
            id.textContent = row.icao24;
            const speed = document.createElement('span');
            speed.textContent = display(row.vitesse_m_s, ' m/s');
            button.append(swatch, name, id, speed);
            button.addEventListener('click', () => select(row, true));
            list.append(button);
        }
        byId('track-status').hidden = liveMode.checked;
        byId('track-status').textContent = !showTracks()
            ? 'Trajectoires masquées.'
            : visibleTracks
                ? `${visibleTracks} appareil(s) avec une trajectoire. Les écarts de plus de 15 minutes coupent la ligne.`
                : 'Aucune trajectoire à tracer pour les relevés affichés.';
        list.hidden = Boolean(selected);
        if (!rows.length) list.textContent = 'Aucun appareil trouvé.';
        if (!selected) return;

        const title = document.createElement('h3');
        title.textContent = selected.callsign || selected.icao24;
        title.className = 'selection-title';
        title.style.setProperty('--track-color', colors.get(selected.icao24));
        const fields = document.createElement('dl');
        for (const [label, value] of [
            ['ICAO24', selected.icao24],
            ['Positions enregistrées', String(selected.track?.length ?? 1)],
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
    byId('show-tracks').addEventListener('change', renderAircraft);
    async function refreshLive() {
        if (liveMode.checked) {
            try {
                const response = await fetch('../data/delta/live/positions.json', { cache: 'no-store' });
                if (!response.ok) throw new Error('Positions indisponibles.');
                const snapshot = await response.json();
                if (liveMode.checked) {
                    const stale = Date.now() / 1000 - snapshot.publication_time > snapshot.interval_seconds * 2;
                    liveStatus.textContent = `Dernière collecte à ${clock(snapshot.publication_time)} · ${snapshot.aircraft.length} appareil(s)`
                        + (stale ? ' · Données anciennes' : '');
                    if (snapshot.publication_time !== lastPublication) {
                        const firstSnapshot = lastPublication === null;
                        lastPublication = snapshot.publication_time;
                        liveAircraft = snapshot.aircraft;
                        selected = selected && liveAircraft.find(row => row.icao24 === selected.icao24);
                        renderAircraft();
                        if (firstSnapshot) recenter();
                    }
                }
            } catch {
                liveStatus.textContent = lastPublication === null
                    ? 'En attente des positions OpenSky.'
                    : `Dernière collecte à ${clock(lastPublication)} · Mise à jour indisponible`;
            }
        }
        window.setTimeout(refreshLive, 15000);
    }

    function changeMapMode() {
        selected = null;
        liveStatus.hidden = !liveMode.checked;
        byId('show-tracks').disabled = liveMode.checked;
        if (liveMode.checked && lastPublication === null) liveStatus.textContent = 'En attente des positions OpenSky.';
        renderAircraft();
        recenter();
    }

    liveMode.addEventListener('change', changeMapMode);
    byId('recenter').disabled = !map;
    byId('recenter').addEventListener('click', recenter);
    changeMapMode();
    refreshLive();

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
}

start().catch(error => { byId('status').textContent = error.message; });
