// Yankiberg : logique de la page (aucune bibliothèque hormis Lightweight Charts).
"use strict";

const etat = { source: "binance", symbole: null, horizon: "1min", symboles: [], flux: null,
               bougies: new Map(), actualites: [] };
const DECALAGE = -new Date().getTimezoneOffset() * 60;   // le graphique affiche l'heure locale
const PAS = { "10s": 10, "1min": 60, "5min": 300 };
const $ = (id) => document.getElementById(id);

// ---------------------------------------------------------------- outils
async function api(chemin) {
  const reponse = await fetch(chemin, { credentials: "same-origin" });
  if (reponse.status === 401) { location.href = "/connexion"; throw new Error("déconnecté"); }
  if (!reponse.ok) throw new Error(`${chemin} : ${reponse.status}`);
  return reponse.json();
}
function prix(v) {
  if (v === null || v === undefined) return "–";
  const d = v >= 1000 ? 2 : v >= 1 ? 4 : v >= 0.01 ? 5 : 8;
  return v.toLocaleString("fr-FR", { minimumFractionDigits: Math.min(d, 2), maximumFractionDigits: d });
}
function pourcent(v) {
  if (v === null || v === undefined) return "–";
  return `${v > 0 ? "+" : ""}${v.toLocaleString("fr-FR", { minimumFractionDigits: 2, maximumFractionDigits: 2 })} %`;
}
function montant(v) {
  if (!v) return "–";
  const u = [[1e9, "Md$"], [1e6, "M$"], [1e3, "k$"]].find(([s]) => v >= s);
  return u ? `${(v / u[0]).toLocaleString("fr-FR", { maximumFractionDigits: 1 })} ${u[1]}` : `${Math.round(v)} $`;
}
function sens(v) { return v > 0 ? "hausse" : v < 0 ? "baisse" : ""; }
function texte(balise, contenu, classe) {          // création d'élément sans innerHTML (pas d'injection)
  const e = document.createElement(balise);
  if (contenu !== undefined) e.textContent = contenu;
  if (classe) e.className = classe;
  return e;
}

// ---------------------------------------------------------------- graphique
const graphique = LightweightCharts.createChart($("graphique"), {
  autoSize: true,
  layout: { background: { color: "#151a21" }, textColor: "#8b95a5", attributionLogo: true },
  grid: { vertLines: { color: "#1e252e" }, horzLines: { color: "#1e252e" } },
  rightPriceScale: { borderColor: "#232a34" },
  timeScale: { borderColor: "#232a34", timeVisible: true, secondsVisible: false, rightOffset: 4,
               shiftVisibleRangeOnNewBar: true },
  crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
});
const bougies = graphique.addSeries(LightweightCharts.CandlestickSeries, {
  upColor: "#16c784", downColor: "#ea3943", borderVisible: false,
  wickUpColor: "#16c784", wickDownColor: "#ea3943",
});
const volumes = graphique.addSeries(LightweightCharts.HistogramSeries, {
  priceFormat: { type: "volume" }, priceScaleId: "volume", lastValueVisible: false, priceLineVisible: false,
});
graphique.priceScale("volume").applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } });
graphique.priceScale("right").applyOptions({ scaleMargins: { top: 0.08, bottom: 0.22 } });   // bougies au-dessus des volumes
const marqueurs = LightweightCharts.createSeriesMarkers(bougies, []);

function versGraphique(b) {
  const t = b.time + DECALAGE;
  return [{ time: t, open: b.open, high: b.high, low: b.low, close: b.close },
          { time: t, value: b.volume, color: b.close >= b.open ? "rgba(22,199,132,.35)" : "rgba(234,57,67,.35)" }];
}
function redessiner() {
  const liste = [...etat.bougies.values()].sort((a, b) => a.time - b.time);
  bougies.setData(liste.map((b) => versGraphique(b)[0]));
  volumes.setData(liste.map((b) => versGraphique(b)[1]));
  placerActualites();
}
function recevoir(nouvelles) {
  // Une bougie plus ancienne que la dernière affichée (barre définitive d'une fenêtre close)
  // impose de tout redessiner ; sinon une simple mise à jour suffit.
  const derniere = Math.max(0, ...etat.bougies.keys());
  let ancienne = false;
  for (const b of nouvelles) {
    const actuelle = etat.bougies.get(b.time);
    if (actuelle && actuelle.definitive && !b.definitive) continue;   // même règle que la base
    if (b.time < derniere) ancienne = true;
    etat.bougies.set(b.time, b);
  }
  if (ancienne) { redessiner(); return; }
  for (const b of nouvelles.sort((a, c) => a.time - c.time)) {
    const [bougie, volume] = versGraphique(etat.bougies.get(b.time));
    bougies.update(bougie); volumes.update(volume);
  }
  placerActualites();
}

// Chaque actualité est rattachée à la bougie qui contient son heure de publication
function placerActualites() {
  const pas = PAS[etat.horizon];
  const parBougie = new Map();
  for (const a of etat.actualites) {
    const t = Math.floor(a.time / pas) * pas;
    if (etat.bougies.has(t)) parBougie.set(t, (parBougie.get(t) || 0) + 1);
  }
  marqueurs.setMarkers([...parBougie.entries()].sort((a, b) => a[0] - b[0]).map(([t, n]) => ({
    time: t + DECALAGE, position: "aboveBar", shape: "circle", color: "#f0c419", text: n > 1 ? String(n) : "",
  })));
}

// ---------------------------------------------------------------- liste et bandeau
function afficherListe() {
  const filtre = $("recherche").value.trim().toUpperCase();
  const corps = $("liste");
  corps.replaceChildren();
  const visibles = etat.symboles.filter((s) => s.symbole.includes(filtre));
  if (!visibles.length) corps.append(texte("div", "Aucun symbole.", "vide"));
  for (const s of visibles) {
    const ligne = texte("div", undefined, "ligne-symbole" + (s.symbole === etat.symbole ? " choisi" : ""));
    ligne.append(texte("span", s.symbole, "nom"), texte("span", prix(s.cours), "nombre"),
                 texte("span", pourcent(s.variation), "nombre " + sens(s.variation)));
    ligne.addEventListener("click", () => choisir(s.symbole));
    corps.append(ligne);
  }
}
function afficherBandeau() {
  const s = etat.symboles.find((x) => x.symbole === etat.symbole);
  $("symbole").textContent = etat.symbole || "–";
  $("classe").textContent = s ? (s.classe || "").replace("_", " ") : "";
  $("st-cours").textContent = s ? prix(s.cours) : "–";
  $("st-var").textContent = s ? pourcent(s.variation) : "–";
  $("st-var").className = s ? sens(s.variation) : "";
  $("st-haut").textContent = s ? prix(s.haut) : "–";
  $("st-bas").textContent = s ? prix(s.bas) : "–";
  $("st-vwap").textContent = s ? prix(s.vwap) : "–";
  $("st-montant").textContent = s ? montant(s.montant) : "–";
  $("st-trades").textContent = s ? s.trades.toLocaleString("fr-FR") : "–";
  document.title = s ? `${s.symbole} ${prix(s.cours)} · Yankiberg` : "Yankiberg";
}
async function chargerSymboles() {
  etat.symboles = await api(`/api/symboles?source=${etat.source}`);
  if (!etat.symbole && etat.symboles.length) await choisir(etat.symboles[0].symbole);
  afficherListe(); afficherBandeau();
}

// ---------------------------------------------------------------- actualités
function afficherActualites() {
  $("actu-symbole").textContent = etat.symbole ? `· ${etat.symbole}` : "";
  const zone = $("actualites");
  zone.replaceChildren();
  if (!etat.actualites.length) zone.append(texte("div", "Aucune actualité pour ce symbole.", "vide"));
  for (const a of etat.actualites) {
    const bloc = texte("div", undefined, "actu");
    const date = new Date(a.time * 1000).toLocaleString("fr-FR", { dateStyle: "short", timeStyle: "short" });
    bloc.append(texte("div", `${date} · ${a.source || ""}`, "meta"));
    const titre = a.url ? texte("a", a.titre) : texte("span", a.titre);
    if (a.url) { titre.href = a.url; titre.target = "_blank"; titre.rel = "noopener noreferrer"; }
    titre.addEventListener("click", (e) => e.stopPropagation());
    bloc.append(titre);
    if (a.resume) bloc.title = a.resume;
    bloc.addEventListener("click", () => {             // centre le graphique sur l'heure de l'actualité
      const t = a.time + DECALAGE, demi = PAS[etat.horizon] * 40;
      graphique.timeScale().setVisibleRange({ from: t - demi, to: t + demi });
    });
    zone.append(bloc);
  }
}

// ---------------------------------------------------------------- choix d'un symbole
async function choisir(symbole) {
  etat.symbole = symbole;
  if (etat.flux) { etat.flux.close(); etat.flux = null; }
  $("direct").classList.remove("actif");
  afficherListe(); afficherBandeau();
  const q = `source=${etat.source}&symbole=${encodeURIComponent(symbole)}&horizon=${etat.horizon}`;
  const [liste, actualites] = await Promise.all([
    api(`/api/barres?${q}`), api(`/api/actualites?symbole=${encodeURIComponent(symbole)}`)]);
  if (etat.symbole !== symbole) return;                  // un autre symbole a été choisi entre-temps
  etat.bougies = new Map(liste.map((b) => [b.time, b]));
  etat.actualites = actualites;
  // Précision de l'échelle des prix adaptée au symbole (BTC : 2 décimales, PEPE : 8)
  const dernier = liste.length ? liste[liste.length - 1].close : 1;
  const precision = dernier >= 1000 ? 2 : dernier >= 1 ? 4 : dernier >= 0.01 ? 6 : 8;
  bougies.applyOptions({ priceFormat: { type: "price", precision, minMove: 10 ** -precision } });
  redessiner();
  // Ouverture sur les 120 dernières bougies : l'échelle des prix s'ajuste à ce qui est visible.
  graphique.applyOptions({ timeScale: { secondsVisible: etat.horizon === "10s" } });
  const n = liste.length;
  if (n) graphique.timeScale().setVisibleLogicalRange({ from: Math.max(0, n - 120), to: n + 4 });
  afficherActualites();
  etat.flux = new EventSource(`/api/flux?${q}`);
  etat.flux.onopen = () => $("direct").classList.add("actif");
  etat.flux.onerror = () => $("direct").classList.remove("actif");
  etat.flux.onmessage = (e) => recevoir(JSON.parse(e.data));
}

// ---------------------------------------------------------------- classements et santé
function remplir(id, liste, valeur, classe) {
  const ol = $(id);
  ol.replaceChildren();
  for (const s of liste) {
    const li = document.createElement("li");
    li.append(texte("span", s.symbole, "nom"), texte("span", valeur(s), "nombre " + classe(s)));
    li.addEventListener("click", () => choisir(s.symbole));
    ol.append(li);
  }
  if (!liste.length) ol.append(texte("li", "–"));
}
async function chargerClassements() {
  const c = await api(`/api/classements?source=${etat.source}`);
  remplir("cl-hausses", c.hausses, (s) => pourcent(s.variation), () => "hausse");
  remplir("cl-baisses", c.baisses, (s) => pourcent(s.variation), () => "baisse");
  remplir("cl-volatils", c.volatils, (s) => `${s.amplitude.toLocaleString("fr-FR", { minimumFractionDigits: 2, maximumFractionDigits: 2 })} %`, () => "");
  remplir("cl-echanges", c.echanges, (s) => montant(s.montant), () => "");
}
async function chargerSante() {
  const services = await api("/api/sante");
  const pire = services.some((s) => s.etat === "panne") ? "panne"
             : services.some((s) => s.etat === "alerte") ? "alerte" : services.length ? "ok" : "";
  const muet = services.length && Math.min(...services.map((s) => s.minutes)) > 10;
  $("sante").className = "sante " + (muet ? "panne" : pire);
  $("sante-texte").textContent = muet ? "Surveillance muette"
    : { ok: "Plateforme opérationnelle", alerte: "Plateforme : alerte", panne: "Plateforme : panne" }[pire] || "Plateforme";
  const detail = $("detail-sante");
  detail.replaceChildren();
  for (const s of services) {
    const ligne = document.createElement("div");
    ligne.append(texte("span", s.service), texte("span", s.etat.toUpperCase(), "etat-" + s.etat),
                 texte("span", `${s.detail} (il y a ${s.minutes} min)`));
    detail.append(ligne);
  }
}

// ---------------------------------------------------------------- événements
$("onglets").addEventListener("click", async (e) => {
  const source = e.target.dataset.source;
  if (!source || source === etat.source) return;
  document.querySelectorAll("#onglets button").forEach((b) => b.classList.toggle("actif", b === e.target));
  etat.source = source; etat.symbole = null;
  await Promise.all([chargerSymboles(), chargerClassements()]);
});
$("horizons").addEventListener("click", (e) => {
  const horizon = e.target.dataset.horizon;
  if (!horizon || horizon === etat.horizon) return;
  document.querySelectorAll("#horizons button").forEach((b) => b.classList.toggle("actif", b === e.target));
  etat.horizon = horizon;
  if (etat.symbole) choisir(etat.symbole);
});
$("recherche").addEventListener("input", afficherListe);
$("sante").addEventListener("click", (e) => { e.stopPropagation(); $("detail-sante").hidden = !$("detail-sante").hidden; });
document.addEventListener("click", () => { $("detail-sante").hidden = true; });
setInterval(() => { $("horloge").textContent = new Date().toLocaleTimeString("fr-FR"); }, 1000);

// ---------------------------------------------------------------- démarrage
(async function demarrer() {
  await Promise.all([chargerSymboles(), chargerClassements(), chargerSante()]);
  setInterval(() => chargerSymboles().catch(console.error), 10000);
  setInterval(() => chargerClassements().catch(console.error), 30000);
  setInterval(() => chargerSante().catch(console.error), 30000);
})().catch(console.error);
