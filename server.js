// server.js
// Microservicio AEMET – caché por zona con refresco vía cron (admin) y lectura pública sin llamadas a AEMET
// --------------------------------------------------------------------------------------------------------
// Cambios mínimos: solo se agrega por zona dentro del MISMO refresh para no machacar avisos al procesar
// varios XML del mismo paquete. No se cambian rutas ni contratos.
// --------------------------------------------------------------------------------------------------------

import express from 'express';
import { fetch } from 'undici';
import * as zlib from 'zlib';
import tar from 'tar-stream';
import crypto from 'crypto';
import { XMLParser } from 'fast-xml-parser';

const app = express();
const PORT = process.env.PORT || 3000;
const UA = 'MT-Neo-Avisos-Zona/2.x';
const AEMET_API_KEY = process.env.AEMET_API_KEY || '';
const AEMET_BASE_URL = process.env.AEMET_BASE_URL || 'https://opendata.aemet.es';
// Segunda vía: los canales públicos de avisos de la web de AEMET (RSS por área, sin clave), que enlazan
// el mismo paquete que OpenData. Ver DOS VÍAS más abajo. AEMET_WEB_URL vacía = solo OpenData.
const AEMET_WEB_URL = (process.env.AEMET_WEB_URL ?? 'https://www.aemet.es').trim().replace(/\/+$/, '');
// Cuando una vía ya ha contestado, cuánto se espera a la otra antes de seguir sin ella.
const ESPERA_OTRA_VIA_MS = (() => {
  const n = Number(String(process.env.ESPERA_OTRA_VIA_MS || '').trim() || '15000');
  return Number.isFinite(n) && n >= 0 ? n : 15000;
})();
// Cada cuánto se mira si la web ha publicado un paquete nuevo, para no esperar al cron (cada 30 min).
// 300 s por defecto; 0 = no se vigila.
const VIGILA_WEB_SEGUNDOS = (() => {
  const txt = String(process.env.VIGILA_WEB_SEGUNDOS || '').trim();
  const n = txt === '' ? 300 : Number(txt);
  return Number.isFinite(n) && n >= 0 ? n : 300;
})();
const CRON_TOKEN = process.env.RENDER_CRON_TOKEN || '';
const CACHE_TTL_SECONDS = parseInt(process.env.CACHE_TTL_SECONDS || '1200', 10); // 20 min por defecto
const AREAS = (process.env.AREAS || '').split(',').map(s => s.trim()).filter(Boolean); // p.ej. "61,62,63"
// Ahorro de descargas: si AEMET devuelve la misma URL de "datos" que la última vez, y ese paquete ya
// está confirmado (ver CONFIRM_MIN_SECONDS) y dentro de plazo (ver FORCE_DOWNLOAD_SECONDS), no se
// vuelve a descargar. DESACTIVADO por defecto (modo observación): se descarga siempre y solo se
// apunta en el log si la URL y el contenido coinciden con los de la última descarga correcta del
// área. Se activa con SKIP_UNCHANGED_DOWNLOAD=1. Antes de activarlo en producción se midió con ese
// log (1 a 6-dic-2026): 17 cambios de contenido, los 17 con URL nueva.
const SKIP_UNCHANGED_DOWNLOAD = /^(1|true)$/i.test(String(process.env.SKIP_UNCHANGED_DOWNLOAD || '').trim());
// Con el ahorro activo, aunque la URL no cambie se vuelve a descargar cada cierto tiempo (2 h por
// defecto). Acota lo que tardaría en entrar un contenido nuevo si la suposición fallara: con el cron
// cada 30 min, entre 2 h y 2 h 30. Un valor no numérico, 0 o negativo equivale a descargar siempre.
const FORCE_DOWNLOAD_SECONDS = (() => {
  const n = Number(String(process.env.FORCE_DOWNLOAD_SECONDS || '').trim() || '7200');
  return Number.isFinite(n) && n > 0 ? n : 0;
})();
// Con el ahorro activo, un paquete no se da por confirmado hasta que una descarga posterior de la
// misma URL trae el mismo contenido, y esa descarga tiene que llegar al menos este tiempo después
// de la primera (20 min por defecto: con el cron cada 30 min, la confirma el primer refresco que
// llegue 20 min o más después, y no vale una llamada hecha antes). La separación evita dar por bueno un paquete
// incompleto que AEMET sirva igual dos veces en pocos minutos (precarga del arranque + cron, o cron
// + otra llamada a /admin/refresh*). 0 = sin separación; un valor no numérico o negativo equivale
// al valor por defecto.
const CONFIRM_MIN_SECONDS = (() => {
  const txt = String(process.env.CONFIRM_MIN_SECONDS || '').trim();
  const n = txt === '' ? 1200 : Number(txt);
  return Number.isFinite(n) && n >= 0 ? n : 1200;
})();

app.use(express.json({ limit: '4mb' }));

// ========================= CACHÉ EN MEMORIA (por zona) =========================
// Mapa zona (6 dígitos) -> { payload:{ query, ficheros, avisos }, fetchedAt:number(ms), stale:boolean }
const cacheZona = new Map();

// ========================= ÚLTIMO PAQUETE PROCESADO (por área) =================
// Mapa área (2 dígitos) -> { via, elaborado, urlDatos, huella, descargadoMs, vistaMs, filesCount, zones, confirmada }
// Solo se apuntan descargas con avisos legibles: una respuesta vacía o ilegible es un fallo de
// descarga y no llega hasta aquí.
// La URL de "datos" que devuelve AEMET lleva en el nombre la hora en que elaboró el paquete, y se
// repite de un refresco a otro mientras no lo reelabora. El ahorro se apoya en que un contenido
// nuevo trae siempre una URL nueva (medido, no garantizado por AEMET). Por eso en cada descarga se
// guarda una huella del contenido y se compara con la anterior: el log [PAQUETE] deja constancia.
// "vistaMs" = cuándo se descargó por primera vez ese contenido con esa URL.
// "confirmada" = una descarga correcta posterior de esa URL, hecha CONFIRM_MIN_SECONDS o más después
// de la primera, trajo el mismo contenido (las descargas fallidas entre medias no cuentan). Mientras
// no lo esté no se omite ninguna descarga: así, si la primera descarga de un paquete nuevo llega
// incompleta pero legible (un tar cortado justo entre dos ficheros), un refresco posterior la vuelve
// a bajar y la corrige, igual que cuando se descarga siempre.
const ultimoPaquete = new Map();
// Pasa a false si alguna vez la misma URL trae un contenido distinto: desde ese momento se descarga
// siempre, aunque el ahorro esté activado.
let urlFiable = true;
// Último refresco bueno de cada área (código de 2 cifras -> ms). Con él, /avisos responde «sin avisos,
// comprobado a tal hora» (200 con lista vacía) para una zona del área que no tiene entrada en la caché,
// en vez de 503 «cache_miss»: así quien lo consume ve la hora del dato y sabe si es viejo (con AEMET
// caída, la hora no avanza). Sin ningún refresco bueno del área desde el arranque, sigue el 503.
const areaOkMs = new Map();
// Cómo ha ido cada vía en cada área (área -> { opendata: {...}, web: {...} }), para /health: si una
// falla y la otra no, el servicio sigue bien y sin esto no se vería.
const estadoVias = new Map();
function anotaVia(area, via, error, elaborado) {
  if (!estadoVias.has(area)) estadoVias.set(area, {});
  const porVia = estadoVias.get(area);
  const v = porVia[via] || (porVia[via] = { ok: null, last_ok: null, last_error_at: null, last_error: null, elaborado: null });
  const iso = new Date().toISOString();
  if (error) { v.ok = false; v.last_error_at = iso; v.last_error = error; }
  else { v.ok = true; v.last_ok = iso; v.elaborado = elaborado ? new Date(elaborado).toISOString() : null; }
}

// ========================= ESTADO GLOBAL DE INGESTA (para /health) =============
const ingestState = {
  last_attempt_at: null,
  last_ok_at: null,
  last_error_at: null,
  last_error_message: null
};

function markIngestAttempt() { ingestState.last_attempt_at = new Date().toISOString(); }
function markIngestOk() {
  ingestState.last_ok_at = new Date().toISOString();
  ingestState.last_error_at = null;
  ingestState.last_error_message = null;
}
function markIngestError(e) {
  ingestState.last_error_at = new Date().toISOString();
  ingestState.last_error_message = errMsg(e);
}

// La API key de AEMET va en la URL del catálogo: nunca debe salir en respuestas,
// mensajes de error ni logs (/avisos y /health son públicos).
function redactKey(s) {
  let out = String(s ?? '').replace(/api_key=[^&\s"'<>]*/gi, 'api_key=***');
  if (AEMET_API_KEY) {
    out = out.split(AEMET_API_KEY).join('***').split(encodeURIComponent(AEMET_API_KEY)).join('***');
  }
  return out;
}
function errMsg(e) { return redactKey(String(e?.message || e)); }

function explainError(msg) {
  if (!msg) return null;
  const m = String(msg).toLowerCase();
  if (m.includes('canal web de aemet sin')) return 'Ninguna de las dos vías de AEMET da los avisos.';
  if (m.includes('http 503')) return 'AEMET no disponible (503 temporal).';
  if (m.includes('http 404')) return 'Recurso de AEMET no encontrado (404).';
  if (m.includes('http 500')) return 'Fallo interno en AEMET (500).';
  if (m.includes('http 429')) return 'Límite de peticiones superado (429).';
  if (m.includes('abort') || m.includes('timeout')) return 'Tiempo de espera agotado al contactar con AEMET.';
  if (m.includes('fetch failed')) return 'Fallo de red al contactar con AEMET.';
  if (m.includes('sin avisos legibles')) return 'AEMET devolvió un fichero de datos vacío o ilegible.';
  if (m.includes('sin "datos"') || m.includes("sin 'datos'")) return 'Catálogo de AEMET sin campo "datos".';
  if (m.includes('invalid xml') || m.includes('unexpected') || m.includes('xml')) return 'XML de AEMET inválido o corrupto.';
  if (m.includes('gzip') || m.includes('tar') || m.includes('des...mpres')) return 'Fichero TAR/XML corrupto o no descomprimible.';
  if (m.includes('falta aemet_api_key')) return 'Configuración: falta la API key de AEMET.';
  if (m.includes('parámetro "area" inválido')) return 'Parámetro "area" inválido (debe ser 2 dígitos).';
  return 'Error de refresco desde AEMET no clasificado.';
}

function nowMs() { return Date.now(); }
function isExpired(entry) {
  if (!entry) return true;
  const ageSec = (nowMs() - entry.fetchedAt) / 1000;
  return ageSec > CACHE_TTL_SECONDS;
}

// ========================= HTTP HELPERS ========================================
// (1) NUEVO: helper de retardo para el backoff
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

/**
 * (1) NUEVO: fetch con reintentos exponenciales + jitter y timeout por intento
 * - retries: nº de reintentos (además del primer intento)
 * - baseDelayMs: backoff base (se multiplica por 2^intento)
 * - timeoutMs: tiempo máximo por intento, incluida la lectura del cuerpo
 * - leer: cómo se lee el cuerpo (res => valor). Va dentro del tiempo máximo: si no, una respuesta que
 *   empieza y se queda colgada a medias bloquearía el refresco y no se llegaría a usar la otra vía.
 * - corte: AbortSignal opcional; al activarse se abandona la petición y no se reintenta.
 */
async function fetchWithRetry(url, opts = {}, { retries = 4, baseDelayMs = 400, timeoutMs = 10000, leer, corte } = {}) {
  for (let attempt = 0; attempt <= retries; attempt++) {
    if (corte?.aborted) throw new Error('petición abandonada');
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(new Error('timeout')), timeoutMs);
    const alCortar = () => ctrl.abort(new Error('petición abandonada'));
    corte?.addEventListener('abort', alCortar, { once: true });
    try {
      const res = await fetch(url, {
        ...opts,
        headers: { 'user-agent': UA, ...(opts.headers || {}) },
        signal: ctrl.signal
      });
      if (!res.ok) {
        const e = new Error(`HTTP ${res.status} al pedir ${redactKey(url)}`);
        e.httpStatus = res.status;
        throw e;
      }
      return leer ? await leer(res) : res; // OK
    } catch (err) {
      // 429 = cuota agotada: reintentar solo agrava el problema, propagamos ya
      if (err?.httpStatus === 429) throw err;
      if (attempt === retries || corte?.aborted) throw err; // último intento, propaga
    } finally {
      clearTimeout(timer);
      corte?.removeEventListener('abort', alCortar);
    }
    const jitter = Math.floor(Math.random() * 250);
    await sleep(baseDelayMs * Math.pow(2, attempt) + jitter);
    // reintenta
  }
}

// (1) CAMBIO: usar fetchWithRetry en estos helpers
function tryFetchJSON(url, corte) {
  return fetchWithRetry(url, {}, { retries: 4, baseDelayMs: 400, timeoutMs: 10000, leer: r => r.json(), corte });
}
function tryFetchText(url, corte) {
  return fetchWithRetry(url, {}, { retries: 4, baseDelayMs: 400, timeoutMs: 10000, leer: r => r.text(), corte });
}
function tryFetchBuffer(url, retries = 4) {
  return fetchWithRetry(url, {}, { retries, baseDelayMs: 400, timeoutMs: 12000, leer: async r => Buffer.from(await r.arrayBuffer()) });
}

// ========================= TAR / GZIP ==========================================
function sha1(buf) { const h = crypto.createHash('sha1'); h.update(buf); return h.digest('hex'); }
async function gunzipIfNeeded(buf) {
  const isGz = buf.length >= 2 && buf[0] === 0x1F && buf[1] === 0x8B;
  if (!isGz) return buf;
  return new Promise((resolve, reject) => {
    zlib.gunzip(buf, (err, out) => err ? reject(err) : resolve(out));
  });
}
async function extractTarEntries(tarBuf) {
  const extract = tar.extract();
  const out = [];
  await new Promise((resolve, reject) => {
    extract.on('entry', (header, stream, next) => {
      const chunks = [];
      stream.on('data', (c) => chunks.push(c));
      stream.on('end', () => {
        const buffer = Buffer.concat(chunks);
        out.push({ name: header.name, size: header.size, sha1: sha1(buffer), buffer });
        next();
      });
      stream.on('error', reject);
    });
    extract.on('finish', resolve);
    extract.on('error', reject);
    extract.end(tarBuf);
  });
  return out;
}
function decodeToString(b) { try { return b.toString('utf8'); } catch { return b.toString('latin1'); } }

// ================== PARSEO CAP v1.2 (normalizado) ======================
const parser = new XMLParser({ ignoreAttributes: false, attributeNamePrefix: '@_', textNodeName: '#text', trimValues: true });
function asArray(x) { return Array.isArray(x) ? x : x == null ? [] : [x]; }


function parseCapXmlWithoutAreas(xmlText) {
  const root = parser.parse(xmlText);
  const alerts = asArray(root?.alert || root?.['cap:alert']);
  return alerts.map((alert) => {
    const header = {
      identifier: alert?.identifier ?? null,
      sender: alert?.sender ?? null,
      sent: alert?.sent ?? null,
      status: alert?.status ?? null,
      msgType: alert?.msgType ?? null,
      scope: alert?.scope ?? null,
      references: alert?.references ?? null,
    };
    const infoList = asArray(alert?.info).map((info) => {
      // Mantenemos todos los campos que tu Programa anterior podía leer
      const category = asArray(info?.category).map(String);
      const responseType = asArray(info?.responseType).map(String);
      const parameters = asArray(info?.parameter).map((p) => ({
        valueName: p?.valueName ?? p?.['@_valueName'] ?? p?.name ?? null,
        value: p?.value ?? p?.['#text'] ?? null,
      }));
      const eventCode = asArray(info?.eventCode).map((ec) => ({
        name: ec?.name ?? ec?.['@_name'] ?? null,
        value: ec?.value ?? ec?.['#text'] ?? null,
      }));

      return {
        language: info?.language ?? null,
        category,
        event: info?.event ?? null,
        responseType,                 // <-- restituido
        urgency: info?.urgency ?? null,
        severity: info?.severity ?? null,
        certainty: info?.certainty ?? null,
        effective: info?.effective ?? null,
        onset: info?.onset ?? null,
        expires: info?.expires ?? null,
        headline: info?.headline ?? null,
        description: info?.description ?? null,
        instruction: info?.instruction ?? null,
        web: info?.web ?? null,       // <-- restituido
        contact: info?.contact ?? null, // <-- restituido
        parameters,                   // <-- restituido
        eventCode                     // <-- restituido
      };
    });
    return { header, info: infoList };
  });
}





function parseCap_FOR_MATCHING(xmlText) {
  const root = parser.parse(xmlText);
  const alerts = asArray(root?.alert || root?.['cap:alert']);
  return alerts.map((alert) => {
    const infos = asArray(alert?.info).map((inf) => {
      const areas = asArray(inf?.area || inf?.areas).map((a) => {
        const geocodes = asArray(a?.geocode || a?.geocodes).map((g) => ({
          valueName: g?.valueName ?? g?.['valueName'] ?? g?.['@_valueName'] ?? null,
          value: g?.value ?? g?.['#text'] ?? null
        }));
        return { areaDesc: a?.areaDesc ?? null, geocodes };
      });
      return { ...inf, areas };
    });
    return { info: infos };
  });
}

function alertHasNonGreenLevel(infos) {
  // Solo la severidad decide el nivel: Minor/Unknown = verde (fuera).
  // (Antes bastaba con urgency/certainty distintas de unknown, y como todos los
  // avisos traen urgency, el filtro de verdes no filtraba nada en la práctica.)
  const arr = asArray(infos);
  for (const inf of arr) {
    const sev = (inf?.severity || '').toLowerCase();
    if (sev && sev !== 'minor' && sev !== 'unknown') return true;
  }
  return false;
}

// Dedup por identifier (gana el "sent" más reciente) y proceso de msgType=Cancel:
// un Cancel elimina los avisos cuyos identifier aparecen en sus references, y el
// propio mensaje Cancel tampoco se sirve.
function consolidateAvisos(avisos) {
  const cancelled = new Set();
  for (const av of avisos) {
    if (String(av?.header?.msgType || '').toLowerCase() !== 'cancel') continue;
    const refs = String(av?.header?.references || '').trim().split(/\s+/).filter(Boolean);
    for (const r of refs) {
      const parts = r.split(','); // formato CAP: "sender,identifier,sent"
      if (parts.length >= 2 && parts[1]) cancelled.add(parts[1]);
    }
  }

  const byId = new Map();
  const sinId = [];
  for (const av of avisos) {
    const h = av?.header || {};
    if (String(h.msgType || '').toLowerCase() === 'cancel') continue;
    if (h.identifier && cancelled.has(h.identifier)) continue;
    if (!h.identifier) { sinId.push(av); continue; }
    const prev = byId.get(h.identifier);
    if (!prev) { byId.set(h.identifier, av); continue; }
    const tPrev = Date.parse(prev?.header?.sent || '') || 0;
    const tNew = Date.parse(h.sent || '') || 0;
    if (tNew >= tPrev) byId.set(h.identifier, av);
  }
  return [...byId.values(), ...sinId];
}

// ¿Todos los info del aviso tienen expires en el pasado? (sin expires parseable => no caducado)
function avisoCaducado(av, nowTs) {
  const infos = asArray(av?.info);
  if (!infos.length) return false;
  let vistos = 0;
  for (const inf of infos) {
    if (!inf?.expires) return false;
    const t = Date.parse(inf.expires);
    if (isNaN(t)) return false;
    vistos++;
    if (t >= nowTs) return false;
  }
  return vistos > 0;
}
function alertLooksGenericCCAA(infos) {
  const arr = asArray(infos);
  for (const inf of arr) {
    const ev = (inf?.event || '').toLowerCase();
    const headline = (inf?.headline || '').toLowerCase();
    if (headline.includes('comunidad') || ev.includes('comunidad')) return true;
  }
  return false;
}
function alertHasZonaByGeocode_WITH_AREAS(parsedAlertWITH_AREAS, zona) {
  const infos = asArray(parsedAlertWITH_AREAS?.info);
  for (const inf of infos) {
    const areas = asArray(inf?.areas);
    for (const a of areas) {
      const geocodes = asArray(a?.geocodes || a?.geocode);
      for (const g of geocodes) {
        const value = g?.value ?? g?.['#text'] ?? '';
        if (String(value).includes(zona)) return true;
      }
    }
  }
  return false;
}
function extractAreaDescsForZona(parsedAlertWITH_AREAS, zona) {
  const out = new Set();
  const infos = asArray(parsedAlertWITH_AREAS?.info);
  for (const inf of infos) {
    const areas = asArray(inf?.areas);
    for (const a of areas) {
      const geocodes = asArray(a?.geocodes || a?.geocode);
      let match = false;
      for (const g of geocodes) {
        const val = (g?.value ?? g?.['#text'] ?? '') + '';
        if (val.includes(zona)) { match = true; break; }
      }
      if (match && a?.areaDesc) out.add(String(a.areaDesc));
    }
  }
  return Array.from(out);
}
function isGenericCCAAFileName(fileName) { return /AFAZ\d{2}VV/i.test(fileName); }
function fileMatchesZonaByName(fileName, zona) { const m = fileName.match(/AFAZ(\d{6})/i); return !!(m && m[1] === zona); }

// ========================= DOS VÍAS PARA EL MISMO PAQUETE =======================
// AEMET publica cada paquete de avisos en dos sitios: OpenData (con clave) y los canales RSS de su web
// (sin clave). Comprobado el 1-ene-2027, con OpenData caída desde el día anterior: los 24 ficheros de la
// última descarga de OpenData eran idénticos byte a byte a los de la web. En cada refresco se pregunta a
// las dos y se usa el paquete más reciente, según la hora de elaboración que lleva en el nombre
// (Z_CAP_C_LEMM_AAAAMMDDhhmmss_AFACnn, en UTC). Con la misma hora, OpenData.
function horaPaquete(texto, area) {
  const m = String(texto).match(new RegExp(`Z_CAP_C_LEMM_(\\d{4})(\\d\\d)(\\d\\d)(\\d\\d)(\\d\\d)(\\d\\d)_AFAC${area}(?!\\d)`));
  if (!m) return null;
  const t = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]);
  // Una hora futura sería un error de AEMET: darla por buena impediría aceptar los paquetes siguientes.
  return t > nowMs() + 3600 * 1000 ? null : t;
}

async function anuncioOpenData(area, corte) {
  if (!AEMET_API_KEY) throw new Error('Falta AEMET_API_KEY en el entorno.');
  const urlCatalogo = `${AEMET_BASE_URL}/opendata/api/avisos_cap/ultimoelaborado/area/${area}?api_key=${encodeURIComponent(AEMET_API_KEY)}`;
  const cat = await tryFetchJSON(urlCatalogo, corte);
  if (!cat?.datos) throw new Error('Respuesta de AEMET sin "datos".');
  return { via: 'opendata', urlCatalogo, urlDatos: cat.datos, urlMetadatos: cat.metadatos || null, elaborado: horaPaquete(cat.datos, area) };
}

async function anuncioWeb(area, corte) {
  const base = `${AEMET_WEB_URL}/documentos_d/eltiempo/prediccion/avisos`;
  const urlCatalogo = `${base}/rss/CAP_AFAC${area}_RSS.xml`;
  const rss = await tryFetchText(urlCatalogo, corte);
  // Del canal solo se toma el nombre del paquete completo del área; la dirección se compone aquí.
  let mejor = null;
  for (const nombre of rss.match(new RegExp(`Z_CAP_C_LEMM_\\d{14}_AFAC${area}\\.tar\\.gz`, 'g')) || []) {
    const elaborado = horaPaquete(nombre, area);
    if (elaborado !== null && (!mejor || elaborado > mejor.elaborado)) mejor = { nombre, elaborado };
  }
  if (!mejor) throw new Error('Canal web de AEMET sin el paquete del área.');
  return { via: 'web', urlCatalogo, urlDatos: `${base}/cap/${mejor.nombre}`, urlMetadatos: null, elaborado: mejor.elaborado };
}

const VIAS = [['opendata', anuncioOpenData], ...(AEMET_WEB_URL ? [['web', anuncioWeb]] : [])];

// Pregunta a las vías a la vez. Espera a que contesten todas, pero desde que una contesta bien solo da
// ESPERA_OTRA_VIA_MS a la otra: con OpenData colgada, sus reintentos tardarían cerca de un minuto por área.
async function buscarAnuncios(area) {
  const anuncios = [];
  const errores = new Map();
  const corte = new AbortController();
  let hayUno;
  const primero = new Promise(r => { hayUno = r; });
  let cerrado = false;
  const todas = Promise.all(VIAS.map(async ([via, buscar]) => {
    try {
      const a = await buscar(area, corte.signal);
      if (!cerrado) { anuncios.push(a); hayUno(); }
    } catch (e) {
      if (!cerrado) errores.set(via, errMsg(e));
    }
  }));
  await Promise.race([todas, primero]);
  let reloj;
  await Promise.race([todas, new Promise(r => { reloj = setTimeout(r, ESPERA_OTRA_VIA_MS); })]);
  clearTimeout(reloj);
  cerrado = true;
  corte.abort();
  for (const [via] of VIAS) {
    if (!errores.has(via) && !anuncios.some(a => a.via === via)) {
      errores.set(via, `timeout: sin respuesta ${ESPERA_OTRA_VIA_MS / 1000} s después de contestar la otra vía`);
    }
  }
  return { anuncios, errores };
}

// ========================= REFRESCO DE ÁREA ====================================
// Los trabajos sobre un área van de uno en uno (cron, arranque, /admin/refresh y vigilancia): si dos se
// cruzaran, el que empezó antes podría escribir un paquete anterior encima del nuevo.
const colaArea = new Map();
function enTurno(area, trabajo) {
  const turno = (colaArea.get(area) || Promise.resolve()).then(trabajo);
  colaArea.set(area, turno.catch(() => {}));
  return turno;
}
function refreshArea(area) { return enTurno(area, () => refrescaPorLasDosVias(area)); }

// Vigilancia: la web publica cada paquete en cuanto AEMET lo elabora, y mirar el canal no gasta cupo de
// OpenData. Si hay uno más nuevo que el que tenemos, se carga ya, sin esperar al cron ni a la otra vía.
// Si no lo hay no toca nada: renovar la hora de lo comprobado sigue siendo cosa del cron.
let vigilando = false;
async function vigilaWeb() {
  if (vigilando) return;
  vigilando = true;
  try {
    for (const area of AREAS) {
      try {
        const anuncio = await anuncioWeb(area);
        const esNuevo = () => anuncio.elaborado > (ultimoPaquete.get(area)?.elaborado ?? -1);
        if (!esNuevo()) continue;
        await enTurno(area, async () => {
          if (!esNuevo()) return; // lo ha cargado el cron mientras esperaba el turno
          await refrescarDesde(area, anuncio, nowMs(), 1);
          anotaVia(area, 'web', null, anuncio.elaborado);
          console.log(`[VIGILA] area=${area} paquete nuevo de ${new Date(anuncio.elaborado).toISOString()}, cargado`
            + ` ${Math.round((nowMs() - anuncio.elaborado) / 1000)} s después de elaborarse`);
        });
      } catch (e) {
        console.warn(`[VIGILA] area=${area} ${errMsg(e)}`);
      }
    }
  } finally {
    vigilando = false;
  }
}

async function refrescaPorLasDosVias(area) {
  const startedMs = nowMs();
  const { anuncios, errores } = await buscarAnuncios(area);
  const txtHora = (a) => a?.elaborado ? new Date(a.elaborado).toISOString() : (a ? 'sin_hora' : 'fallo');
  const deVia = (via) => anuncios.find(a => a.via === via);

  // Nunca se cambia un paquete por otro anterior: si solo contesta la vía que va retrasada, se conserva
  // lo que hay y no se renueva su hora (no se ha comprobado que siga vigente).
  const tenemos = ultimoPaquete.get(area)?.elaborado ?? null;
  const candidatos = anuncios
    .filter(a => {
      if (tenemos === null || a.elaborado === null || a.elaborado >= tenemos) return true;
      errores.set(a.via, `paquete de ${txtHora(a)}, anterior al que ya tenemos`);
      return false;
    })
    .sort((a, b) => ((b.elaborado ?? -1) - (a.elaborado ?? -1))
      || (VIAS.findIndex(v => v[0] === a.via) - VIAS.findIndex(v => v[0] === b.via)));

  let resultado = null;
  let usada = null;
  for (let i = 0; i < candidatos.length && !resultado; i++) {
    const quedaOtra = i < candidatos.length - 1;
    try {
      // Si queda otra vía, un solo reintento: es mejor probar con ella que insistir.
      resultado = await refrescarDesde(area, candidatos[i], startedMs, quedaOtra ? 1 : 4);
      usada = candidatos[i].via;
    } catch (e) {
      errores.set(candidatos[i].via, errMsg(e));
    }
  }

  for (const [via] of VIAS) anotaVia(area, via, errores.get(via) || null, deVia(via)?.elaborado);
  console.log(`[VIAS] area=${area} ${VIAS.map(([via]) => `${via}=${txtHora(deVia(via))}`).join(' ')} usada=${usada || 'ninguna'}`
    + (errores.size ? ` errores=${JSON.stringify(Object.fromEntries(errores))}` : ''));
  if (!resultado) throw new Error(VIAS.map(([via]) => `${via}: ${errores.get(via)}`).join('; '));
  return resultado;
}

async function refrescarDesde(area, anuncio, startedMs, reintentos) {
  const { via, urlCatalogo, urlDatos, urlMetadatos, elaborado } = anuncio;

  const previo = ultimoPaquete.get(area);
  const mismaUrl = !!previo && previo.urlDatos === urlDatos;
  const paquete = redactKey(String(urlDatos)).split('/').pop(); // nombre del paquete, para el log

  // Solo con el ahorro activado: mismo paquete que la última descarga correcta, ya confirmado por una
  // segunda descarga igual => no se descarga. Se renueva la marca de tiempo de las zonas del área,
  // para que sigan constando como recién comprobadas.
  if (SKIP_UNCHANGED_DOWNLOAD && urlFiable && mismaUrl && previo.confirmada
      && (nowMs() - previo.descargadoMs) / 1000 < FORCE_DOWNLOAD_SECONDS) {
    const areaCode = String(area).padStart(2, '0');
    const ahoraMs = nowMs();
    const ahoraIso = new Date(ahoraMs).toISOString();
    for (const [zona, entry] of cacheZona.entries()) {
      if (!zona.startsWith(areaCode)) continue;
      entry.fetchedAt = ahoraMs;
      if (entry.payload?.query) entry.payload.query.last_success_at = ahoraIso;
    }
    console.log(`[PAQUETE] area=${area} via=${via} paquete=${paquete} url=igual descarga=no`);
    areaOkMs.set(areaCode, ahoraMs);
    return { area, via, unchanged: true, filesCount: previo.filesCount, zones: previo.zones, ms: nowMs() - startedMs };
  }

  const dataBuf = await tryFetchBuffer(urlDatos, reintentos);

  // Extraemos (TAR o XML suelto)
  let entries = [];
  let isTar = true;
  let alertasXmlSuelto = 0; // solo si la descarga no es un tar: cuántas alertas CAP traía
  try {
    const maybeGz = await gunzipIfNeeded(dataBuf);
    try { entries = await extractTarEntries(maybeGz); isTar = true; }
    catch { entries = [{ name: 'single.xml', size: maybeGz.length, sha1: sha1(maybeGz), buffer: maybeGz }]; isTar = false; }
  } catch (e) {
    throw new Error(`No se pudo descomprimir/explorar el fichero de datos: ${errMsg(e)}`);
  }

  const nowIso = new Date().toISOString();
  const ficheros = [];                         // trazabilidad para la respuesta
  const usedFilesByZona = new Map();           // zona -> Set(fileName)
  const pendingByZona = new Map();             // ⚠️ NUEVO: acumulador local por zona durante este refresh

  const baseQuery = {
    area,
    url_catalogo: redactKey(urlCatalogo),
    url_datos: urlDatos,
    url_metadatos: urlMetadatos,
    last_success_at: nowIso,
    via
  };

  if (isTar) {
    for (const ent of entries) { ficheros.push({ name: ent.name, size: ent.size, sha1: ent.sha1, matched_by: null }); }
    const areaCode = String(area).padStart(2, '0');

    for (const e of entries) {
      if (!e.name.toLowerCase().endsWith('.xml')) continue;
      if (isGenericCCAAFileName(e.name)) continue;

      const fileName = e.name;
      const xml = decodeToString(e.buffer);
      const parsedWithAreas = parseCap_FOR_MATCHING(xml);
      const parsedWithoutAreas = parseCapXmlWithoutAreas(xml);

      const posiblesZonas = new Set();
      const m = fileName.match(/AFAZ(\d{6})/i);
      if (m && m[1].startsWith(areaCode)) posiblesZonas.add(m[1]);

      for (const pa of parsedWithAreas) {
        for (const inf of asArray(pa.info)) {
          for (const areaObj of asArray(inf.areas || [])) {
            for (const g of asArray(areaObj.geocodes || areaObj.geocode || [])) {
              const val = g?.value ?? g?.['#text'] ?? '';
              const matches = String(val).match(/\b\d{6}\b/g) || [];
              for (const z of matches) if (String(z).startsWith(areaCode)) posiblesZonas.add(String(z));
            }
          }
        }
      }

      for (const zona of posiblesZonas) {
        const avisos = [];
        const matchedByName = fileMatchesZonaByName(fileName, zona);

        for (let i = 0; i < parsedWithoutAreas.length; i++) {
          const aSinAreas = parsedWithoutAreas[i];
          const aConAreas = parsedWithAreas[i];

          const matched = matchedByName || (aConAreas ? alertHasZonaByGeocode_WITH_AREAS(aConAreas, zona) : false);
          if (!matched) continue;
          // Los Cancel pasan siempre: consolidateAvisos los usa para anular avisos y luego los descarta
          const esCancel = String(aSinAreas?.header?.msgType || '').toLowerCase() === 'cancel';
          if (!esCancel && !alertHasNonGreenLevel(aSinAreas?.info)) continue;
          if (!esCancel && alertLooksGenericCCAA(aSinAreas?.info)) continue;

          const areaDescs = extractAreaDescsForZona(aConAreas, zona);
          avisos.push({ file: fileName, ...aSinAreas, areaDescs });

          if (!usedFilesByZona.has(zona)) usedFilesByZona.set(zona, new Set());
          usedFilesByZona.get(zona).add(fileName);
        }

        // ================== CAMBIO MINIMO: ACUMULAR, NO ESCRIBIR AÚN ==================
        if (avisos.length > 0) upsertZona(zona, avisos, ficheros, baseQuery);
      }
    }
  } else {
    const fileName = entries[0]?.name || 'single.xml';
    const xml = decodeToString(entries[0].buffer);
    const parsedWithAreas = parseCap_FOR_MATCHING(xml);
    const parsedWithoutAreas = parseCapXmlWithoutAreas(xml);
    // Solo cuenta si de verdad es un XML (empieza por "<"): un tar cortado a medias cae aquí y el
    // parser, que es tolerante, llegaría a leer una alerta sin cerrar.
    alertasXmlSuelto = /^﻿?\s*</.test(xml) ? parsedWithoutAreas.length : 0;
    const areaCode = String(area).padStart(2, '0');
    const posiblesZonas = new Set();

    const m = fileName.match(/AFAZ(\d{6})/i);
    if (m && m[1].startsWith(areaCode)) posiblesZonas.add(m[1]);

    for (const pa of parsedWithAreas) {
      for (const inf of asArray(pa.info)) {
        for (const areaObj of asArray(inf.areas || [])) {
          for (const g of asArray(areaObj.geocodes || areaObj.geocode || [])) {
            const val = g?.value ?? g?.['#text'] ?? '';
            const matches = String(val).match(/\b\d{6}\b/g) || [];
            for (const z of matches) if (String(z).startsWith(areaCode)) posiblesZonas.add(String(z));
          }
        }
      }
    }

    for (const zona of posiblesZonas) {
      const avisos = [];
      for (let i = 0; i < parsedWithoutAreas.length; i++) {
        const aSinAreas = parsedWithoutAreas[i];
        const aConAreas = parsedWithAreas[i];
        const matched = aConAreas ? alertHasZonaByGeocode_WITH_AREAS(aConAreas, zona) : false;
        if (!matched) continue;
        const esCancel = String(aSinAreas?.header?.msgType || '').toLowerCase() === 'cancel';
        if (!esCancel && !alertHasNonGreenLevel(aSinAreas?.info)) continue;
        if (!esCancel && alertLooksGenericCCAA(aSinAreas?.info)) continue;

        const areaDescs = extractAreaDescsForZona(aConAreas, zona);
        avisos.push({ file: fileName, ...aSinAreas, areaDescs });

        if (!usedFilesByZona.has(zona)) usedFilesByZona.set(zona, new Set());
        usedFilesByZona.get(zona).add(fileName);
      }
      if (avisos.length > 0) upsertZona(zona, avisos, [{ name: fileName }], baseQuery);
    }
  }

  // ================== LA DESCARGA TIENE QUE TRAER AVISOS LEGIBLES ==================
  // Un paquete de AEMET trae siempre ficheros XML, también cuando todos los avisos son verdes. Una
  // respuesta 200 con el cuerpo vacío o con otra cosa (HTML de error, JSON, un tar sin XML) NO es
  // "un área sin avisos": es una descarga fallida. Se lanza el error ANTES de tocar la caché, que se
  // queda como estaba. (Antes se tomaba por una foto vacía y borraba los avisos vigentes del área
  // hasta el refresco siguiente.)
  const descargaLegible = isTar
    ? entries.some(e => e.name.toLowerCase().endsWith('.xml'))
    : alertasXmlSuelto > 0;
  if (!descargaLegible) {
    throw new Error(`Datos de AEMET sin avisos legibles (${dataBuf.length} bytes): no es un tar con XML ni un XML CAP.`);
  }

  // ================== CAMBIO MINIMO: COMMIT FINAL A CACHÉ POR ZONA ==================
  for (const [zona, acc] of pendingByZona.entries()) {
    const ficherosFiltrados = acc.usedFiles.size
      ? acc.ficheros.filter(f => acc.usedFiles.has(f.name))
      : acc.ficheros;

    const newPayload = {
      query: { ...baseQuery, zona },
      ficheros: ficherosFiltrados,
      avisos: consolidateAvisos(acc.avisos)
    };
    cacheZona.set(zona, { payload: newPayload, fetchedAt: nowMs(), stale: false });
  }

  // ================== PURGA: zonas del área sin avisos en este snapshot ==================
  // Un refresh con éxito es la foto completa del área: las zonas cacheadas de este área
  // que no aparecen ahora pasan a servir avisos:[] (200 con lista vacía, no 503) en vez
  // de quedarse congeladas con avisos antiguos.
  {
    const areaCode = String(area).padStart(2, '0');
    for (const zona of cacheZona.keys()) {
      if (!zona.startsWith(areaCode) || pendingByZona.has(zona)) continue;
      cacheZona.set(zona, {
        payload: { query: { ...baseQuery, zona }, ficheros: [], avisos: [] },
        fetchedAt: nowMs(),
        stale: false
      });
    }
  }

  // Huella del contenido descargado: nombre y sha1 de cada fichero, sin depender del orden.
  const huella = sha1(Buffer.from(entries.map(e => `${e.name}:${e.sha1}`).sort().join('\n')));
  const filesCount = isTar ? (entries?.length || 0) : 1;
  const urlTxt = !previo ? 'primera' : (mismaUrl ? 'igual' : 'distinta');
  const contenidoTxt = !previo ? 'primero' : (previo.huella === huella ? 'igual' : 'distinto');
  // Mismo paquete que la descarga anterior: misma URL y mismo contenido. vistaMs se conserva mientras
  // lo sea; con una URL o un contenido nuevos vuelve a empezar.
  const mismoPaquete = mismaUrl && previo.huella === huella;
  const vistaMs = mismoPaquete ? previo.vistaMs : nowMs();
  // Confirmada (ver ultimoPaquete): mismo paquete, y han pasado CONFIRM_MIN_SECONDS o más desde su
  // primera descarga. Una vez confirmado, lo sigue estando mientras no cambie.
  const confirmada = mismoPaquete
    && (previo.confirmada || (nowMs() - previo.vistaMs) / 1000 >= CONFIRM_MIN_SECONDS);
  console.log(`[PAQUETE] area=${area} via=${via} paquete=${paquete} url=${urlTxt} contenido=${contenidoTxt} descarga=si`
    + ` tar=${isTar ? 'si' : 'no'} ficheros=${filesCount} zonas=${pendingByZona.size}`
    + ` bytes=${dataBuf.length} huella=${huella.slice(0, 8)} confirmado=${confirmada ? 'si' : 'no'}`);
  if (mismaUrl && previo.huella !== huella) {
    // La suposición no se cumple: no se vuelve a omitir ninguna descarga en este proceso.
    urlFiable = false;
    console.error(`[PAQUETE] ATENCION area=${area}: la misma URL ha traido un contenido distinto; no se omitiran descargas`);
  }

  // Se apunta el paquete solo al final, con la caché ya escrita: si la descarga falla, llega vacía
  // o ilegible, o el procesado lanza un error, no se apunta nada y el siguiente refresco lo vuelve
  // a descargar. Por eso lo apuntado es siempre una descarga con avisos legibles.
  ultimoPaquete.set(area, { via, elaborado: elaborado ?? previo?.elaborado ?? null, urlDatos, huella, descargadoMs: nowMs(), vistaMs, filesCount, zones: pendingByZona.size, confirmada });
  areaOkMs.set(String(area).padStart(2, '0'), nowMs());

  return { area, via, filesCount, zones: pendingByZona.size, ms: nowMs() - startedMs };

  // ================== upsertZona: ACUMULA EN pendingByZona ==================
  function upsertZona(zona, nuevosAvisos, fileList, ctxQuery) {
    if (!zona || !nuevosAvisos?.length) return;

    if (!pendingByZona.has(zona)) {
      pendingByZona.set(zona, {
        avisos: [],
        ficheros: fileList.slice(),     // guardamos referencia del catálogo de ficheros
        usedFiles: new Set()
      });
    }
    const acc = pendingByZona.get(zona);

    // Agrega avisos de este fichero
    for (const av of nuevosAvisos) acc.avisos.push(av);

    // Marca ficheros usados realmente por la zona (para trazabilidad)
    const usedSet = usedFilesByZona.get(zona) || new Set();
    for (const f of fileList) {
      if (usedSet.has(f.name)) acc.usedFiles.add(f.name);
    }
  }
}

// ========================= AUTH PARA ENDPOINTS ADMIN ===========================
function requireCronToken(req, res, next) {
  // Solo por cabecera (el token en query string acaba en logs de peticiones)
  // y comparación en tiempo constante.
  const token = Buffer.from(String(req.headers['x-cron-token'] || ''));
  const expected = Buffer.from(CRON_TOKEN);
  const ok = CRON_TOKEN.length > 0
    && token.length === expected.length
    && crypto.timingSafeEqual(token, expected);
  if (!ok) {
    const e = new Error('No autorizado (X-Cron-Token incorrecto o ausente).');
    e.status = 401;
    return next(e);
  }
  next();
}

// ========================= ENDPOINTS PÚBLICOS ==================================
app.get('/', (req, res) => res.json({ ok: true, name: 'aemet-avisos-zona-cache' }));

// Evita el ruido de 404 de los crawlers y pide no ser indexado
app.get('/robots.txt', (req, res) => res.type('text/plain').send('User-agent: *\nDisallow: /\n'));

app.get('/health', (req, res) => {
  const last = {
    attempt: ingestState.last_attempt_at,
    ok: ingestState.last_ok_at,
    error: ingestState.last_error_at
  };

  const lastOk = ingestState.last_ok_at ? new Date(ingestState.last_ok_at) : null;
  const lastErr = ingestState.last_error_at ? new Date(ingestState.last_error_at) : null;

  const showError = !!ingestState.last_error_message && (!lastOk || (lastErr && lastErr >= lastOk));
  const last_refresh_error = showError ? ingestState.last_error_message : null;
  const last_refresh_error_explained = showError ? explainError(ingestState.last_error_message) : null;

  const sample = Array.from(cacheZona.keys()).slice(0, 5);
  res.json({
    ok: true,
    zones_cached: cacheZona.size,
    sample_zones: sample,
    ttl_seconds: CACHE_TTL_SECONDS,
    last_refresh_at: last.attempt,
    last_refresh_ok: last.ok,
    last_refresh_error,
    last_refresh_error_explained,
    // Por área: de qué vía son los avisos que se sirven, cuándo los elaboró AEMET y cómo va cada vía
    areas: Object.fromEntries([...estadoVias].map(([area, vias]) => {
      const p = ultimoPaquete.get(area);
      return [area, { via: p?.via ?? null, elaborado: p?.elaborado ? new Date(p.elaborado).toISOString() : null, vias }];
    }))
  });
});

app.get('/avisos', (req, res) => {
  try {
    const zona = String(req.query.zona || '').trim();
    assertZona(zona);

    const entry = cacheZona.get(zona);
    if (!entry) {
      // Zona sin entrada: si su área se ha refrescado bien, es que no tiene avisos (en ese refresco).
      const areaCode = zona.slice(0, 2);
      const okMs = AREAS.some(a => String(a).padStart(2, '0') === areaCode) ? areaOkMs.get(areaCode) : undefined;
      if (okMs === undefined) return res.status(503).json({ error: 'cache_miss', zona });
      const expired = isExpired({ fetchedAt: okMs });
      return res.json({
        query: { zona, sin_avisos: true },
        ficheros: [],
        avisos: [],
        stale: expired,
        cache: { fetched_at: new Date(okMs).toISOString(), ttl_seconds: CACHE_TTL_SECONDS, expired }
      });
    }

    const expired = isExpired(entry);
    const payload = {
      ...entry.payload,
      // Los avisos ya caducados (expires en el pasado) no se sirven
      avisos: (entry.payload?.avisos || []).filter(av => !avisoCaducado(av, nowMs())),
      stale: Boolean(entry.stale || expired),
      cache: {
        fetched_at: new Date(entry.fetchedAt).toISOString(),
        ttl_seconds: CACHE_TTL_SECONDS,
        expired
      }
    };
    return res.json(payload);
  } catch (err) {
    return res.status(err?.status || 500).json({ error: errMsg(err) });
  }
});

// (Depuración opcional)
app.get('/areas/status', (req, res) => {
  try {
    const out = [];
    for (const [zona, entry] of cacheZona.entries()) {
      out.push({
        zona,
        avisos: entry?.payload?.avisos?.length || 0,
        fetched_at: new Date(entry.fetchedAt).toISOString(),
        expired: isExpired(entry),
      });
    }
    out.sort((a, b) => a.zona.localeCompare(b.zona));
    res.json({ ok: true, zonas: out });
  } catch (e) {
    res.status(500).json({ ok: false, error: errMsg(e) });
  }
});

// ========================= ENDPOINTS ADMIN (SIN CAMBIOS DE RUTA) ===============
app.post('/admin/refresh', requireCronToken, async (req, res) => {
  try {
    const area = String(req.query.area || '').trim();
    if (!/^\d{2}$/.test(area)) {
      const e = new Error('Parámetro "area" inválido. Debe ser 2 dígitos (p.ej. 61).');
      e.status = 400;
      throw e;
    }
    markIngestAttempt();
    const r = await refreshArea(area);
    markIngestOk();
    res.json({ ok: true, refreshed: r });
  } catch (err) {
    markIngestError(err);
    res.status(err?.status || 500).json({ ok: false, error: errMsg(err) });
  }
});

// Refresca todas las AREAS en secuencia y actualiza el estado de ingesta.
// Compartido por /admin/refresh-all y la precarga del arranque.
// Si ya hay un barrido en curso (boot + cron + manual pueden coincidir),
// se reutiliza su promesa en vez de lanzar otro y duplicar peticiones a AEMET.
let refreshEnCurso = null;
function refreshAllAreas() {
  if (refreshEnCurso) return refreshEnCurso;
  refreshEnCurso = doRefreshAllAreas().finally(() => { refreshEnCurso = null; });
  return refreshEnCurso;
}

async function doRefreshAllAreas() {
  markIngestAttempt();

  const results = [];
  for (const area of AREAS) {
    try {
      const r = await refreshArea(area);
      results.push({ area, ok: true, refreshed: r });
    } catch (e) {
      results.push({ area, ok: false, error: errMsg(e) });
    }
  }

  // (2) CAMBIO: reflejar éxito parcial y también registrar errores
  const anyOk = results.some(r => r.ok);
  const anyFail = results.some(r => !r.ok);

  if (anyOk) {
    // Hubo al menos un área con éxito: actualizamos last_ok_at
    markIngestOk();
  }
  if (anyFail) {
    // Registramos los errores para diagnóstico
    const errors = results.filter(r => !r.ok).map(r => `area ${r.area}: ${r.error}`).join(' | ');
    markIngestError(new Error(errors));
  }

  return results;
}

app.post('/admin/refresh-all', requireCronToken, async (req, res) => {
  try {
    if (!AREAS.length) {
      const e = new Error('No hay AREAS configuradas en el entorno.');
      e.status = 400;
      throw e;
    }

    const results = await refreshAllAreas();
    const anyOk = results.some(r => r.ok);
    // Si TODAS las áreas fallan devolvemos 502: el curl -f del cron marca el run como fallido
    res.status(anyOk ? 200 : 502).json({ ok: anyOk, results });
  } catch (err) {
    markIngestError(err);
    res.status(err?.status || 500).json({ ok: false, error: errMsg(err) });
  }
});

// ========================= 404 Y ERRORES EN JSON ===============================
// (evita el HTML con stack trace del handler por defecto de Express)
app.use((req, res) => res.status(404).json({ error: 'not_found' }));
app.use((err, req, res, next) => {
  res.status(err?.status || 500).json({ ok: false, error: errMsg(err) });
});

// ========================= ARRANQUE ============================================
app.listen(PORT, () => {
  console.log(`AEMET avisos por zona – caché escuchando en :${PORT}`);
  console.log(`[PAQUETE] ahorro de descargas: ${!SKIP_UNCHANGED_DOWNLOAD
    ? 'desactivado (modo observación: se descarga siempre)'
    : (FORCE_DOWNLOAD_SECONDS > 0
      ? `ACTIVADO (descarga forzada cada ${FORCE_DOWNLOAD_SECONDS} s; confirmación con ${CONFIRM_MIN_SECONDS} s de separación)`
      : 'activado, pero FORCE_DOWNLOAD_SECONDS no es mayor que 0: se descarga siempre')}`);
  // Precarga: tras un deploy/reinicio la caché en memoria queda vacía; en vez de
  // esperar al siguiente cron (hasta 30 min de 503 cache_miss), refrescamos ya.
  if ((AEMET_API_KEY || AEMET_WEB_URL) && AREAS.length) {
    refreshAllAreas()
      .then(results => console.log('[BOOT] Precarga de caché:', JSON.stringify(results)))
      .catch(e => console.error('[BOOT] Precarga fallida:', errMsg(e)));
  }
  if (AEMET_WEB_URL && VIGILA_WEB_SEGUNDOS > 0 && AREAS.length) {
    setInterval(vigilaWeb, VIGILA_WEB_SEGUNDOS * 1000);
    console.log(`[VIGILA] se mira el canal web de AEMET cada ${VIGILA_WEB_SEGUNDOS} s`);
  }
});

// ========================= VALIDACIONES ========================================
function assertZona(zona) {
  if (!/^\d{6}$/.test(zona)) {
    const e = new Error('Parámetro "zona" inválido. Debe ser 6 dígitos (p.ej. 612903).');
    e.status = 400;
    throw e;
  }
}
