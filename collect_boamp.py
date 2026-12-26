#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ARKO — collecte des marchés publics en cours depuis le BOAMP (données ouvertes DILA).

Source : jeu de données « BOAMP » (Licence Ouverte / Open Licence Etalab), exposé en
API Opendatasoft par la DILA.
  https://www.data.gouv.fr/datasets/api-boamp
  https://boamp-datadila.opendatasoft.com/explore/dataset/boamp/api/
Complément : TED, le journal officiel européen (API publique, sans compte, réutilisation autorisée avec mention
de la source). Un avis déjà présent au BOAMP n'est jamais repris de TED : même numéro de procédure européen.

Principes :
  - aucune donnée inventée : un champ absent reste null et la page affiche « Non communiqué » ;
  - la source originale (URL de l'avis BOAMP) est conservée pour chaque marché ;
  - les marchés dont la date limite est dépassée sont marqués « clos » puis supprimés ;
  - en cas d'erreur, le fichier précédent n'est PAS écrasé par un fichier vide ;
  - les noms de champs de l'API sont détectés au lancement (commande `inspect`) :
    si le schéma évolue, le collecteur le dit clairement au lieu de produire des données fausses.

Usage (Python 3.8+, aucune dépendance) :
  python3 collect_boamp.py inspect                 # affiche le schéma réel et 3 exemples
  python3 collect_boamp.py collect                 # produit marches.json
  python3 collect_boamp.py collect --days 60 --out marches.json
  python3 collect_boamp.py selftest                # teste la normalisation sur un faux serveur local
"""
import argparse, datetime as dt, json, os, re, sys, time, unicodedata, urllib.parse, urllib.request, urllib.error

BASE = os.environ.get("ARKO_BOAMP_BASE",
        "https://boamp-datadila.opendatasoft.com/api/explore/v2.1/catalog/datasets/boamp")
UA = "ARKO-collecte-marches/1.0 (+contact: a renseigner)"
PAGE = 30
SCHEMA = 2

# ------------------------------------------------------------------ géographie
REGIONS = {
 "Auvergne-Rhône-Alpes": {"01":"Ain","03":"Allier","07":"Ardèche","15":"Cantal","26":"Drôme","38":"Isère","42":"Loire","43":"Haute-Loire","63":"Puy-de-Dôme","69":"Rhône","73":"Savoie","74":"Haute-Savoie"},
 "Bourgogne-Franche-Comté": {"21":"Côte-d'Or","25":"Doubs","39":"Jura","58":"Nièvre","70":"Haute-Saône","71":"Saône-et-Loire","89":"Yonne","90":"Territoire de Belfort"},
 "Bretagne": {"22":"Côtes-d'Armor","29":"Finistère","35":"Ille-et-Vilaine","56":"Morbihan"},
 "Centre-Val de Loire": {"18":"Cher","28":"Eure-et-Loir","36":"Indre","37":"Indre-et-Loire","41":"Loir-et-Cher","45":"Loiret"},
 "Corse": {"2A":"Corse-du-Sud","2B":"Haute-Corse"},
 "Grand Est": {"08":"Ardennes","10":"Aube","51":"Marne","52":"Haute-Marne","54":"Meurthe-et-Moselle","55":"Meuse","57":"Moselle","67":"Bas-Rhin","68":"Haut-Rhin","88":"Vosges"},
 "Hauts-de-France": {"02":"Aisne","59":"Nord","60":"Oise","62":"Pas-de-Calais","80":"Somme"},
 "Île-de-France": {"75":"Paris","77":"Seine-et-Marne","78":"Yvelines","91":"Essonne","92":"Hauts-de-Seine","93":"Seine-Saint-Denis","94":"Val-de-Marne","95":"Val-d'Oise"},
 "Normandie": {"14":"Calvados","27":"Eure","50":"Manche","61":"Orne","76":"Seine-Maritime"},
 "Nouvelle-Aquitaine": {"16":"Charente","17":"Charente-Maritime","19":"Corrèze","23":"Creuse","24":"Dordogne","33":"Gironde","40":"Landes","47":"Lot-et-Garonne","64":"Pyrénées-Atlantiques","79":"Deux-Sèvres","86":"Vienne","87":"Haute-Vienne"},
 "Occitanie": {"09":"Ariège","11":"Aude","12":"Aveyron","30":"Gard","31":"Haute-Garonne","32":"Gers","34":"Hérault","46":"Lot","48":"Lozère","65":"Hautes-Pyrénées","66":"Pyrénées-Orientales","81":"Tarn","82":"Tarn-et-Garonne"},
 "Pays de la Loire": {"44":"Loire-Atlantique","49":"Maine-et-Loire","53":"Mayenne","72":"Sarthe","85":"Vendée"},
 "Provence-Alpes-Côte d'Azur": {"04":"Alpes-de-Haute-Provence","05":"Hautes-Alpes","06":"Alpes-Maritimes","13":"Bouches-du-Rhône","83":"Var","84":"Vaucluse"},
 "Outre-mer": {"971":"Guadeloupe","972":"Martinique","973":"Guyane","974":"La Réunion","976":"Mayotte"},
}
DEPT_NAME = {d: n for r in REGIONS.values() for d, n in r.items()}
DEPT_REGION = {d: r for r, ds in REGIONS.items() for d in ds}

# ------------------------------------------------------------------ outils
def now_utc():
    return dt.datetime.now(dt.timezone.utc)

def iso(d):
    return d.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def deacc(s):
    return "".join(c for c in unicodedata.normalize("NFD", s or "") if unicodedata.category(c) != "Mn").lower()

def norm_key(s):
    return re.sub(r"[^a-z0-9]+", " ", deacc(s)).strip()

def clean(s):
    if s is None:
        return None
    if isinstance(s, (list, tuple)):
        s = ", ".join(str(x) for x in s if x not in (None, ""))
    s = re.sub(r"\s+", " ", str(s)).strip()
    return s or None

# Pauses (secondes) entre deux tentatives : l'API du BOAMP a parfois des incidents de plusieurs
# minutes (erreur 500/502/503). On patiente jusqu'à ~16 min au total avant d'abandonner.
RETRY_DELAYS = [5, 15, 30, 60, 120, 180, 240, 300]

def http_json(url, timeout=60, delays=None, corps=None):
    delays = RETRY_DELAYS if delays is None else delays
    last = None
    for i in range(len(delays) + 1):
        try:
            req = urllib.request.Request(url, corps, {"User-Agent": UA, "Accept": "application/json", "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", "replace")[:300]
            except Exception:
                pass
            last = "HTTP %s %s" % (e.code, body)
            if e.code in (400, 401, 403, 404):
                break
        except Exception as e:  # réseau, timeout, JSON invalide
            last = repr(e)
        if i < len(delays):
            print("  API indisponible (%s), nouvel essai dans %d s (%d/%d)" % (str(last).splitlines()[0][:80], delays[i], i + 1, len(delays)), file=sys.stderr, flush=True)
            time.sleep(delays[i])
    raise RuntimeError("Requête échouée : %s\n  URL : %s" % (last, url))

def api(path, **params):
    q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    return http_json("%s/%s?%s" % (BASE, path, q))

# ------------------------------------------------------------------ détection du schéma
# Pour chaque information, liste de noms de champs possibles (le premier présent est utilisé).
CAND = {
 "id":         ["idweb", "id", "id_annonce", "numero_annonce"],
 "ref":        ["reference", "ref_consultation", "idweb", "id"],
 "titre":      ["objet", "intitule", "titre"],
 "acheteur":   ["nomacheteur", "acheteur", "nom_acheteur"],
 "pub":        ["dateparution", "date_parution", "date_publication"],
 "limite":     ["datelimitereponse", "date_limite_reponse", "date_limite"],
 "dept":       ["code_departement", "departement", "code_departement_prestation"],
 "nature":     ["nature_libelle", "nature"],
 "famille":    ["famille_libelle", "famille"],
 "typemarche": ["type_marche", "typemarche"],
 "descr":      ["descripteur_libelle", "descripteur_code", "descripteurs"],
 "url":        ["url_avis", "urlavis", "url"],
 "donnees":    ["donnees", "data"],
}

def detect_fields(sample):
    keys = list(sample.keys())
    m = {}
    for k, names in CAND.items():
        m[k] = next((n for n in names if n in keys), None)
    return m

def required_ok(m):
    miss = [k for k in ("id", "titre", "pub") if not m.get(k)]
    return miss

# ------------------------------------------------------------------ extraction « donnees »
def parse_donnees(v):
    if isinstance(v, (dict, list)):
        return v
    if isinstance(v, str) and v.strip()[:1] in "{[":
        try:
            return json.loads(v)
        except Exception:
            return None
    return None

def walk(o, path=()):
    if isinstance(o, dict):
        for k, v in o.items():
            yield path + (k,), v
            yield from walk(v, path + (k,))
    elif isinstance(o, list):
        for i, v in enumerate(o):
            yield from walk(v, path)

# Clés explicitement reconnues (liste blanche : on préfère ne rien afficher que se tromper).
AMOUNT_KEYS = {"val_estimee_total", "val_estimee_totale", "valeur_estimee", "valeur_estimee_totale", "valeurestimee", "val_total", "val_totale"}
PROFIL_KEYS = {"url_participation", "adresse_url_participation", "url_profil_acheteur", "url_document", "adresse_url_document", "url_dce", "adresse_internet"}

def to_number(v):
    if isinstance(v, dict):
        for kk in ("#text", "text", "value", "valeur", "_"):
            if kk in v:
                return to_number(v[kk])
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.replace(" ", "").replace(" ", "").replace(",", ".")
        if re.fullmatch(r"\d+(\.\d+)?", s):
            return float(s)
    return None

def extract_amount(don):
    if not don:
        return None
    for path, v in walk(don):
        if path[-1].lower() in AMOUNT_KEYS:
            n = to_number(v)
            # devise : si une devise est indiquée et n'est pas EUR, on s'abstient
            cur = v.get("@currency") or v.get("currency") if isinstance(v, dict) else None
            if n and n > 0 and (not cur or str(cur).upper() == "EUR"):
                return round(n)
    return None

def extract_urls(don):
    out = []
    if not don:
        return out
    for path, v in walk(don):
        if path[-1].lower() in PROFIL_KEYS and isinstance(v, str) and re.match(r"https?://", v.strip()):
            u = v.strip()
            if u not in [x["url"] for x in out]:
                kind = "profil" if path[-1].lower() in ("url_participation", "adresse_url_participation", "url_profil_acheteur") else "dce"
                out.append({"url": u, "kind": kind})
    return out

def extract_lots(don):
    lots = []
    if not don:
        return lots
    for path, v in walk(don):
        if path[-1].upper() == "LOT" and isinstance(v, (dict, list)):
            items = v if isinstance(v, list) else [v]
            for it in items:
                if not isinstance(it, dict):
                    continue
                title = None
                for kk in ("INTITULE", "TITRE", "intitule", "titre"):
                    if kk in it:
                        t = it[kk]
                        title = clean(t.get("#text") if isinstance(t, dict) else t)
                        break
                num = clean(it.get("NUM_LOT") or it.get("NO_LOT") or it.get("@NUM") or it.get("numero"))
                if title or num:
                    lots.append({"num": num, "intitule": title})
            if lots:
                break
    return lots[:60]


# ------------------------------------------------------------------ format eForms (avis européens/JOUE)
import html as _html

def _txt(v):
    """texte d'un noeud eForms ({'#text':..}, liste de langues, ou chaîne)"""
    if isinstance(v, list):
        for x in v:
            if isinstance(x, dict) and x.get("@languageID") in ("FRA", "fra", "fr"):
                return _txt(x)
        return _txt(v[0]) if v else None
    if isinstance(v, dict):
        return _txt(v.get("#text"))
    if isinstance(v, (str, int, float)):
        return clean(_html.unescape(str(v)))
    return None

def _as_list(v):
    return v if isinstance(v, list) else ([] if v is None else [v])

def eforms_root(don):
    ef = don.get("EFORMS") if isinstance(don, dict) else None
    ef = ef[0] if isinstance(ef, list) and ef else ef
    if isinstance(ef, dict):
        for k, v in ef.items():
            v = v[0] if isinstance(v, list) and v else v
            if isinstance(v, dict) and k.endswith("Notice"):
                return v
    return None

def _d(v):
    """noeud eForms -> dict (premier élément si le noeud est une liste ; {} sinon)"""
    if isinstance(v, list):
        v = v[0] if v else None
    return v if isinstance(v, dict) else {}

def extract_eforms(don):
    """Champs lisibles dans un avis eForms. Liste blanche de chemins : rien n'est déduit.
    Toute structure inattendue donne des champs vides, jamais une erreur."""
    out = {"description": None, "profil": None, "montant": None, "lots": [], "docs": [], "modalites": None, "cpv": None, "cn": None, "procedure": None}
    try:
        r = eforms_root(don)
        if not r:
            return out
        out["procedure"] = _txt(r.get("cbc:ContractFolderID"))
        pp = _d(r.get("cac:ProcurementProject"))
        cp = _txt(_d(pp.get("cac:MainCommodityClassification")).get("cbc:ItemClassificationCode"))
        if cp and re.fullmatch(r"\d{8}", cp):
            out["cpv"] = cp
        cn = _txt(pp.get("cbc:ProcurementTypeCode"))
        out["cn"] = cn.lower() if cn else None
        d = _txt(pp.get("cbc:Description"))
        out["description"] = d[:700] if d else None
        n = _txt(pp.get("cbc:Note"))
        out["modalites"] = n[:700] if n else None
        prof = _txt(_d(r.get("cac:ContractingParty")).get("cbc:BuyerProfileURI"))
        if prof and re.match(r"https?://", prof):
            out["profil"] = prof
        am = _d(pp.get("cac:RequestedTenderTotal")).get("cbc:EstimatedOverallContractAmount")
        am = _d(am)
        if am and str(am.get("@currencyID", "EUR")).upper() == "EUR":
            v = to_number(am.get("#text"))
            if v and v > 0:
                out["montant"] = round(v)
        for lot in _as_list(r.get("cac:ProcurementProjectLot")):
            lot = _d(lot)
            if not lot:
                continue
            num = _txt(lot.get("cbc:ID"))
            lp = _d(lot.get("cac:ProcurementProject"))
            title = _txt(lp.get("cbc:Name"))
            lm = None
            la = _d(_d(lp.get("cac:RequestedTenderTotal")).get("cbc:EstimatedOverallContractAmount"))
            if la and str(la.get("@currencyID", "EUR")).upper() == "EUR":
                x = to_number(la.get("#text"))
                lm = round(x) if x and x > 0 else None
            if num and num.upper().startswith("LOT-"):
                num = num.split("-")[-1].lstrip("0") or "0"
            if title or num:
                out["lots"].append({"num": num, "intitule": title, "montant": lm})
            tt = _d(lot.get("cac:TenderingTerms"))
            for ref in _as_list(tt.get("cac:CallForTendersDocumentReference")):
                uri = _txt(_d(_d(_d(ref).get("cac:Attachment")).get("cac:ExternalReference")).get("cbc:URI"))
                if uri and re.match(r"https?://", uri) and uri not in [x["url"] for x in out["docs"]]:
                    out["docs"].append({"label": "Dossier de consultation (DCE)", "url": uri})
        out["lots"] = out["lots"][:60]
        out["docs"] = out["docs"][:10]
    except Exception:
        return {"description": None, "profil": None, "montant": None, "lots": [], "docs": [], "modalites": None, "cpv": None, "cn": None, "procedure": None}
    return out



def extract_fnsimple(don):
    """Avis nationaux « FNSimple » : description et valeur estimée, aux chemins explicites uniquement."""
    out = {"description": None, "montant": None}
    try:
        nm = _d(_d(_d(don.get("FNSimple")).get("initial")).get("natureMarche"))
        d = _txt(nm.get("description"))
        out["description"] = d[:700] if d else None
        ve = _d(nm.get("valeurEstimee"))
        if str(ve.get("@devise", "EUR")).upper() == "EUR":
            v = to_number(ve.get("valeur"))
            if v and v > 0:
                out["montant"] = round(v)
    except Exception:
        pass
    return out

# ------------------------------------------------------------------ règles métier ARKO : marchés de TRAVAUX BTP uniquement
RULES_VERSION = 2
# Familles CPV de la division 45. Une famille à False est exclue des données publiées (45500000 : désactivée par défaut).
CPV_FAMILIES = {"45000000": True, "45100000": True, "45200000": True, "45300000": True, "45400000": True, "45500000": False}
CPV_LABELS = {"45000000": "Travaux de construction", "45100000": "Préparation de chantier", "45200000": "Construction et génie civil",
              "45300000": "Équipement du bâtiment", "45400000": "Parachèvement de bâtiment", "45500000": "Location de matériel de construction avec opérateur"}

def cpv_family(code):
    return (code[:3] + "00000") if code and re.fullmatch(r"\d{8}", code) else None

def legacy_cpv(don):
    """CPV principal d'un avis national (hors eForms) : uniquement un champ explicitement 'principal',
    jamais un CPV de lot ni un CPV complémentaire."""
    if not don:
        return None
    code_re = re.compile(r"(?<!\d)(\d{8})(?!\d)")
    for path, v in walk(don):
        up = [p.upper() for p in path]
        if any("LOT" in p for p in up):
            continue
        k = up[-1]
        txt = v.get("#text") if isinstance(v, dict) else v
        if not isinstance(txt, (str, int)):
            continue
        m = code_re.search(str(txt))
        if not m:
            continue
        in_cpv = any("CPV" in p for p in up[:-1])
        if (k in ("PRINCIPAL", "CODE_PRINCIPAL", "CPV_PRINCIPAL", "OBJET_PRINCIPAL", "CLASSPRINCIPALE", "CLASS_PRINCIPALE") and in_cpv) \
                or k in ("CPV_PRINCIPAL", "CODE_CPV_PRINCIPAL"):
            return m.group(1)
    for path, v in walk(don):  # CPV unique, sans distinction principal/supplémentaire
        if path[-1].upper() == "CPV" and isinstance(v, str) and not any("LOT" in p.upper() for p in path):
            codes = code_re.findall(v)
            if len(codes) == 1:
                return codes[0]
    return None

_EXCL_START = re.compile(r"^(?:(?:mission|marche|accord[- ]cadre|prestations?)\s+(?:de|d|des)?\s*)*(?:maitrise d.?oeuvre|moe\b|etudes?\b|diagnostics?\b|assistance|prestations? intellectuelles?|controle technique|nettoyage|fournitures?\b|achats?\b|acquisitions?\b|conseil|coordination s)")
_EXCL_ANY = re.compile(r"maitrise d.?oeuvre|architect|bureaux? d.?etudes?|diagnostics?|assistance (?:a la |a )?maitrise d.?ouvrage|\bamo\b|nettoyage|fournitures?\b|achat|conseil|prestations? intellectuelles?|maintenance|entretien courant|controle technique")

def objet_exclu(titre):
    t = deacc(titre or "").replace("œ", "oe").replace("æ", "ae").replace("’", "'")
    t = re.sub(r"\s+", " ", t).strip()
    if _EXCL_START.search(t):
        return True
    if _EXCL_ANY.search(t) and not re.search(r"\btravaux\b", t):
        return True  # un vrai marché de travaux (« travaux de ... ») n'est pas rejeté pour une prestation accessoire
    return False

def classify(it):
    """(accepté, motif de rejet). Toute incertitude sur la nature ou le CPV principal = rejet."""
    if it.get("type_marche") != "travaux":
        return False, "nature_non_travaux"
    if it.get("_cn") in ("services", "supplies"):
        return False, "nature_contradictoire"
    cpv = it.get("cpv")
    if not cpv:
        return False, "cpv_principal_non_confirme"
    if not cpv.startswith("45"):
        return False, "cpv_hors_division_45"
    if not CPV_FAMILIES.get(cpv_family(cpv), False):
        return False, "famille_cpv_desactivee"
    if objet_exclu(it.get("titre")):
        return False, "objet_exclu"
    return True, None

# ------------------------------------------------------------------ normalisation
def _paris_offset_hours(dt_utc):
    """Décalage de Paris (1 h hiver, 2 h été) sans dépendre de tzdata (Windows)."""
    import datetime as _d
    def last_sunday(y, m):
        d = _d.datetime(y, m, 31, 1, 0)
        while d.weekday() != 6:
            d -= _d.timedelta(days=1)
        return d
    y = dt_utc.year
    return 2 if last_sunday(y, 3) <= dt_utc < last_sunday(y, 10) else 1

def to_date(v, convert=True):
    """Date ou date-heure ISO. Si convert, une heure portant un décalage (Z, +00:00…) est convertie en heure de Paris ;
    sinon (avis nationaux, dont l'heure est déjà locale malgré le suffixe +00:00) l'heure est conservée telle quelle."""
    import datetime as _d
    s = clean(v)
    if not s:
        return None
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::\d{2}(?:\.\d+)?)?\s*(Z|[+-]\d{2}:?\d{2})?)?", s)
    if m:
        y, mo, d, hh, mi, tz = m.groups()
        if hh is None:
            return "%s-%s-%s" % (y, mo, d)
        if tz and convert:
            off = 0 if tz == "Z" else (1 if tz[0] == "+" else -1) * (int(tz[1:3]) * 60 + int(tz[-2:]))
            utc = _d.datetime(int(y), int(mo), int(d), int(hh), int(mi)) - _d.timedelta(minutes=off)
            loc = utc + _d.timedelta(hours=_paris_offset_hours(utc))
            return loc.strftime("%Y-%m-%dT%H:%M")
        return "%s-%s-%sT%s:%s" % (y, mo, d, hh, mi)
    m = re.match(r"(\d{2})/(\d{2})/(\d{4})", s)
    if m:
        return "%s-%s-%s" % (m.group(3), m.group(2), m.group(1))
    return None

def norm_type(*vals):
    t = deacc(" ".join(v for v in (clean(x) for x in vals) if v))
    if "travaux" in t:
        return "travaux"
    if "fourniture" in t:
        return "fournitures"
    if "service" in t:
        return "services"
    return None

def split_depts(v):
    if v is None:
        return []
    items = v if isinstance(v, list) else re.split(r"[,;/ ]+", str(v))
    out = []
    for it in items:
        it = str(it).strip().upper()
        if re.fullmatch(r"\d{1}", it):
            it = "0" + it
        if it in DEPT_NAME and it not in out:
            out.append(it)
    return out

def normalize(rec, m, fetched_at):
    g = lambda k: rec.get(m[k]) if m.get(k) else None
    rid = clean(g("id"))
    titre = clean(g("titre"))
    pub = to_date(g("pub"))
    if not rid or not titre or not pub:
        return None
    nature = clean(g("nature"))
    famille = clean(g("famille"))
    if deacc(nature or "").find("attribution") >= 0 or deacc(famille or "").find("attribution") >= 0 or "resultat" in deacc(nature or ""):
        return None  # avis d'attribution : pas une consultation en cours
    don = parse_donnees(g("donnees"))
    depts = split_depts(g("dept"))
    regions = sorted({DEPT_REGION[d] for d in depts})
    urls = extract_urls(don)
    ef = extract_eforms(don)
    fns = extract_fnsimple(don) if isinstance(don, dict) else {"description": None, "montant": None}
    profil = next((u["url"] for u in urls if u["kind"] == "profil"), None) or ef["profil"]
    descr = g("descr")
    if isinstance(descr, str):
        descr = [x.strip() for x in re.split(r"[;|]", descr) if x.strip()]
    docs = [{"label": "Document de la consultation (DCE)", "url": u["url"]} for u in urls if u["kind"] == "dce"] or ef["docs"]
    return {
        "id": "boamp:" + rid,
        "ref": clean(g("ref")) or rid,
        "titre": titre,
        "acheteur": clean(g("acheteur")),
        "departements": depts,
        "regions": regions,
        "lieu": ", ".join("%s (%s)" % (DEPT_NAME[d], d) for d in depts) or None,
        "nature": nature,
        "type_marche": norm_type(g("typemarche"), nature, famille),
        "descripteurs": [clean(x) for x in (descr or []) if clean(x)][:12],
        "description": ef["description"] or fns["description"],
        "date_publication": pub[:10],
        "date_limite": to_date(g("limite"), convert=eforms_root(don) is not None),
        "montant": extract_amount(don) or ef["montant"] or fns["montant"],
        "lots": extract_lots(don) or ef["lots"],
        "documents": docs,
        "modalites": ef["modalites"],
        "source": "BOAMP",
        "url_avis": clean(g("url")),
        "cpv": ef["cpv"] or legacy_cpv(don),
        "_cn": ef["cn"],
        "procedure": ef["procedure"],
        "url_profil": profil,
        "maj": fetched_at,
        "vu": fetched_at,
    }

def dedupe_key(it):
    return "%s|%s|%s" % (norm_key(it.get("acheteur") or "")[:60], norm_key(it["titre"])[:90], (it.get("date_limite") or "")[:10])

def is_open(it, ref=None):
    ref = ref or now_utc()
    dl = it.get("date_limite")
    if not dl:
        return None  # inconnu : ne jamais afficher comme « ouvert »
    d = dt.datetime.strptime(dl[:16] if "T" in dl else dl[:10] + "T23:59", "%Y-%m-%dT%H:%M").replace(tzinfo=dt.timezone.utc)
    return d >= ref

# ------------------------------------------------------------------ TED (journal officiel européen)
TED_API = os.environ.get("ARKO_TED_API", "https://api.ted.europa.eu/v3/notices/search")
TED_CHAMPS = ["publication-number", "publication-date", "title-proc", "description-proc", "buyer-name", "procedure-identifier",
              "contract-nature-main-proc", "main-classification-proc", "classification-cpv", "estimated-value-proc", "estimated-value-cur-proc",
              "deadline-receipt-tender-date-lot", "deadline-receipt-tender-time-lot", "deadline-receipt-request-date-lot", "deadline-receipt-request-time-lot",
              "place-of-performance-subdiv-proc", "place-of-performance-subdiv-lot", "place-of-performance-post-code-proc", "place-of-performance-post-code-lot",
              "document-url-lot", "internal-identifier-proc", "identifier-lot", "title-lot", "estimated-value-lot", "estimated-value-cur-lot"]
# Codes européens NUTS 3 -> département
NUTS3 = dict(x.split(":") for x in (
    "FR101:75 FR102:77 FR103:78 FR104:91 FR105:92 FR106:93 FR107:94 FR108:95 FRB01:18 FRB02:28 FRB03:36 FRB04:37 FRB05:41 FRB06:45 "
    "FRC11:21 FRC12:58 FRC13:71 FRC14:89 FRC21:25 FRC22:39 FRC23:70 FRC24:90 FRD11:14 FRD12:50 FRD13:61 FRD21:27 FRD22:76 "
    "FRE11:59 FRE12:62 FRE21:02 FRE22:60 FRE23:80 FRF11:67 FRF12:68 FRF21:08 FRF22:10 FRF23:51 FRF24:52 FRF31:54 FRF32:55 FRF33:57 FRF34:88 "
    "FRG01:44 FRG02:49 FRG03:53 FRG04:72 FRG05:85 FRH01:22 FRH02:29 FRH03:35 FRH04:56 FRI11:24 FRI12:33 FRI13:40 FRI14:47 FRI15:64 "
    "FRI21:19 FRI22:23 FRI23:87 FRI31:16 FRI32:17 FRI33:79 FRI34:86 FRJ11:11 FRJ12:30 FRJ13:34 FRJ14:48 FRJ15:66 FRJ21:09 FRJ22:12 "
    "FRJ23:31 FRJ24:32 FRJ25:46 FRJ26:65 FRJ27:81 FRJ28:82 FRK11:03 FRK12:15 FRK13:43 FRK14:63 FRK21:01 FRK22:07 FRK23:26 FRK24:38 "
    "FRK25:42 FRK26:69 FRK27:73 FRK28:74 FRL01:04 FRL02:05 FRL03:06 FRL04:13 FRL05:83 FRL06:84 FRM01:2A FRM02:2B "
    "FRY10:971 FRY20:972 FRY30:973 FRY40:974 FRY50:976").split())
# TED n'a pas de mots-clés : on nomme les métiers d'après les codes CPV de l'avis, avec le vocabulaire du BOAMP.
CPV_METIERS = {"45111": "Démolition", "45112": "Terrassement", "45210": "Bâtiment", "45211": "Bâtiment", "45212": "Bâtiment", "45213": "Bâtiment",
               "45214": "Bâtiment", "45215": "Bâtiment", "45216": "Bâtiment", "45221": "Génie civil", "45223": "Génie civil", "45231": "Canalisations", "45232": "Réseaux divers",
               "45233": "Voirie", "45236": "Equipement sportif", "45240": "Génie civil", "45261": "Couverture", "45262": "Gros oeuvre", "45310": "Electricité",
               "45311": "Electricité", "45312": "Alarme", "45313": "Ascenseur", "45315": "Electricité", "45316": "Eclairage public", "45317": "Electricité",
               "45320": "Isolation", "45321": "Isolation", "45330": "Plomberie (travaux)", "45331": "Chauffage (travaux)", "45332": "Plomberie (travaux)",
               "45340": "Clôture", "45342": "Clôture", "45343": "Sécurité incendie", "45410": "Plâtrerie", "45420": "Menuiserie", "45421": "Menuiserie",
               "45430": "Revêtements de sols", "45431": "Carrelage", "45432": "Revêtements de sols", "45440": "Peinture (travaux)", "45442": "Peinture (travaux)",
               "45443": "Ravalement"}

def fetch_ted(jours):
    """Avis de travaux en France publiés sur TED depuis `jours` jours, du plus récent au plus ancien."""
    out, page = [], 1
    q = ("place-of-performance-country-proc=FRA AND classification-cpv=45* AND contract-nature=works AND form-type=competition "
         "AND publication-date>=today(-%d) SORT BY publication-date DESC" % jours)
    while True:
        js = http_json(TED_API, delays=[5, 30, 60], corps=json.dumps({"query": q, "fields": TED_CHAMPS, "limit": 250, "page": page}).encode())
        lot = js.get("notices") or []
        out.extend(lot)
        if not lot or len(out) >= js.get("totalNoticeCount", 0):
            return out
        page += 1

def normalize_ted(n, fetched_at):
    def fr(v):  # texte {langue: valeur ou liste} : le français d'abord
        if isinstance(v, dict):
            v = v.get("fra") or next(iter(v.values()), None)
        return _txt(v[0] if isinstance(v, list) and v else v)
    num, proc, titre = n.get("publication-number"), n.get("procedure-identifier"), fr(n.get("title-proc"))
    if not num or not proc or not titre:
        return None
    limites = []
    for t in ("tender", "request"):  # remise des offres, ou des candidatures en procédure restreinte
        jours, heures = (_as_list(n.get("deadline-receipt-%s-%s-lot" % (t, x))) for x in ("date", "time"))
        for i, j in enumerate(jours):
            limites.append(to_date(j[:10] + "T" + heures[i]) if len(heures) == len(jours) else j[:10])
    depts = split_depts([NUTS3.get(c) for c in _as_list(n.get("place-of-performance-subdiv-proc")) + _as_list(n.get("place-of-performance-subdiv-lot"))])
    if not depts:
        cps = [str(c) for c in _as_list(n.get("place-of-performance-post-code-proc")) + _as_list(n.get("place-of-performance-post-code-lot"))]
        depts = split_depts([c[:3] if c.startswith("97") else c[:2] for c in cps if re.fullmatch(r"\d{5}", c)])
    cpv = _as_list(n.get("main-classification-proc"))
    val = to_number(n.get("estimated-value-proc")) if n.get("estimated-value-cur-proc") == "EUR" else None
    desc = fr(n.get("description-proc"))
    urls = [_txt(u) for u in _as_list(n.get("document-url-lot"))]
    urls = list(dict.fromkeys(u for u in urls if u and re.match(r"https?://", u)))
    nums, titres, vals = _as_list(n.get("identifier-lot")), n.get("title-lot") or {}, _as_list(n.get("estimated-value-lot"))
    titres = _as_list(titres.get("fra") or next(iter(titres.values()), None))
    # listes parallèles : un intitulé ou un montant n'est repris que si chaque lot a le sien
    titres = titres if len(titres) == len(nums) else [None] * len(nums)
    vals = vals if len(vals) == len(nums) and set(_as_list(n.get("estimated-value-cur-lot"))) == {"EUR"} else [None] * len(nums)
    lots = [{"num": x.split("-")[-1].lstrip("0") or "0", "intitule": _txt(t), "montant": round(to_number(v)) if to_number(v) else None}
            for x, t, v in zip(nums, titres, vals)]
    return {
        "id": "ted:" + proc,  # numéro de procédure : reste le même quand l'avis est rectifié
        "ref": fr(n.get("internal-identifier-proc")) or num,
        "titre": titre,
        "acheteur": fr(n.get("buyer-name")),
        "departements": depts,
        "regions": sorted({DEPT_REGION[d] for d in depts}),
        "lieu": ", ".join("%s (%s)" % (DEPT_NAME[d], d) for d in depts) or None,
        "nature": "Avis de marché",
        "type_marche": "travaux" if n.get("contract-nature-main-proc") == "works" else None,
        "descripteurs": list(dict.fromkeys(CPV_METIERS[c[:5]] for c in cpv + _as_list(n.get("classification-cpv")) if c[:5] in CPV_METIERS))[:12],
        "description": desc[:700] if desc else None,
        "date_publication": n["publication-date"][:10],
        "date_limite": min(limites, default=None),
        "montant": round(val) if val else None,
        "lots": lots[:60],
        "documents": [{"label": "Dossier de consultation (DCE)", "url": u} for u in urls[:10]],
        "modalites": None,
        "source": "TED",
        "url_avis": "https://ted.europa.eu/fr/notice/-/detail/" + num,
        "cpv": cpv[0] if cpv else None,
        "procedure": proc,
        "url_profil": None,
        "maj": fetched_at,
        "vu": fetched_at,
    }

def ajouter_ted(items, notices, fetched_at, t0, connues=()):
    """Ajoute à items les avis TED encore ouverts, retenus par les mêmes règles et absents du BOAMP. Rend leur nombre."""
    vues = {i["procedure"] for i in items.values() if i.get("procedure")} | set(connues)
    # avis nationaux du BOAMP : sans numéro de procédure, on compare acheteur + objet, ou objet + date limite
    cle = lambda i: "%s|%s" % (norm_key(i["titre"])[:60], (i.get("date_limite") or "")[:10])
    objets = {f(i) for i in items.values() for f in (dedupe_key, cle)}
    total = 0
    for n in notices:  # du plus récent au plus ancien : le dernier rectificatif l'emporte
        try:
            it = normalize_ted(n, fetched_at)
        except Exception as e:
            print("  avis TED ignoré (format inattendu) : %s" % e)
            continue
        if not it or it["procedure"] in vues:
            continue
        vues.add(it["procedure"])
        if not is_open(it, t0) or not classify(it)[0] or objets & {dedupe_key(it), cle(it)}:
            continue
        objets |= {dedupe_key(it), cle(it)}
        items[it["id"]] = it
        total += 1
    return total

# ------------------------------------------------------------------ collecte
def fetch_window(m, d0, d1, log):
    """Tous les enregistrements publiés entre d0 et d1 (inclus) avec échéance non dépassée.
    Si une page échoue (réseau, avis très volumineux), elle est redécoupée en pages plus petites ;
    un avis isolé impossible à récupérer est ignoré et signalé (jamais deviné)."""
    out, offset = [], 0
    where = "%s >= date'%s' AND %s <= date'%s'" % (m["pub"], d0, m["pub"], d1)
    if m.get("limite"):
        where += " AND %s >= date'%s'" % (m["limite"], now_utc().strftime("%Y-%m-%d"))
    order = "%s desc, %s desc" % (m["pub"], m["id"])  # tri stable : pas de doublon ni d'oubli entre pages
    def get(off, lim):
        return api("records", where=where, order_by=order, limit=lim, offset=off)
    total = None
    while True:
        try:
            js = get(offset, PAGE)
            res = js.get("results", [])
            total = js.get("total_count", total or 0)
            step = PAGE
        except RuntimeError:
            res, step = [], 0
            for lim in (10, 1):
                try:
                    got = []
                    pos = offset
                    while pos < offset + PAGE and (total is None or pos < total):
                        try:
                            js = get(pos, lim)
                            got.extend(js.get("results", []))
                            total = js.get("total_count", total or 0)
                        except RuntimeError:
                            if lim == 1:
                                log.append("avis n° %d de la fenêtre %s→%s non récupérable (réseau) : ignoré" % (pos, d0, d1))
                            else:
                                raise
                        pos += lim
                    res, step = got, PAGE
                    break
                except RuntimeError:
                    continue
            if not step:
                raise
        out.extend(res)
        offset += step or PAGE
        if not res and step == 0 or offset >= (total or 0) or offset >= 10000 - PAGE:
            if (total or 0) > 10000 - PAGE:
                log.append("fenêtre %s→%s tronquée (%d enregistrements, plafond API)" % (d0, d1, total))
            break
    return out

def cmd_inspect(a):
    js = api("records", limit=3, order_by="dateparution desc")
    res = js.get("results", [])
    if not res:
        print("Aucun enregistrement renvoyé (réponse :", json.dumps(js)[:300], ")")
        return 1
    print("Champs disponibles (%d) :" % len(res[0]))
    for k, v in res[0].items():
        print("  - %-32s %s" % (k, (json.dumps(v, ensure_ascii=False)[:90])))
    m = detect_fields(res[0])
    print("\nCorrespondance utilisée :")
    for k, v in m.items():
        print("  %-11s -> %s" % (k, v or "(non trouvé)"))
    miss = required_ok(m)
    if miss:
        print("\n!! Champs indispensables introuvables :", miss, "— le collecteur ne peut pas démarrer.")
    json.dump(res, open("boamp_sample.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("\n3 exemples bruts enregistrés dans boamp_sample.json (à me transmettre pour calage).")
    return 0 if not miss else 2

def cmd_collect(a):
    t0 = now_utc()
    fetched_at = iso(t0)
    log = []
    src = {"id": "boamp", "name": "BOAMP", "status": "actif", "last_success": None, "count": 0, "error": None}
    old = {}
    if os.path.exists(a.out):
        try:
            old = json.load(open(a.out, encoding="utf-8"))
        except Exception:
            old = {}
    try:
        probe = api("records", limit=1, order_by="dateparution desc")
        if not probe.get("results"):
            raise RuntimeError("l'API ne renvoie aucun enregistrement")
        m = detect_fields(probe["results"][0])
        miss = required_ok(m)
        if miss:
            raise RuntimeError("schéma inattendu, champs introuvables : %s. Lancez `inspect`." % miss)
        raw = []
        day = t0.date()
        start = day - dt.timedelta(days=a.days)
        w0 = start
        while w0 <= day:
            w1 = min(w0 + dt.timedelta(days=6), day)
            part = fetch_window(m, w0.isoformat(), w1.isoformat(), log)
            print("  %s → %s : %d enregistrements" % (w0, w1, len(part)))
            raw.extend(part)
            w0 = w1 + dt.timedelta(days=1)
        items = {}
        skipped = 0
        errs_rec = 0
        bilan = {"recus": 0, "rejets": {}}
        rejets = []
        diag = []
        for rec in raw:
            try:
                it = normalize(rec, m, fetched_at)
            except Exception as e:
                errs_rec += 1
                if errs_rec <= 3:
                    print("  avis ignoré (format inattendu) : %s" % e)
                continue
            if not it:
                skipped += 1
                continue
            ok, why = classify(it)
            bilan["recus"] += 1
            if not ok:
                bilan["rejets"][why] = bilan["rejets"].get(why, 0) + 1
                rejets.append({"id": it["id"], "titre": it["titre"], "motif": why, "cpv": it.get("cpv"), "type_marche": it.get("type_marche")})
                if why == "cpv_principal_non_confirme" and len(diag) < 3 and eforms_root(parse_donnees(rec.get(m["donnees"]) if m.get("donnees") else None)) is None:
                    diag.append(rec)
                continue
            it.pop("_cn", None)
            items[it["id"]] = it
        # dédoublonnage (rectificatifs, republications)
        procedures = {i["procedure"] for i in items.values() if i["procedure"]}
        seen_key = {}
        for it in sorted(items.values(), key=lambda x: x["date_publication"], reverse=True):
            k = dedupe_key(it)
            if k in seen_key:
                items.pop(it["id"], None)
                bilan["doublons"] = bilan.get("doublons", 0) + 1
            else:
                seen_key[k] = it["id"]
        src["count"] = len(items)
        src["last_success"] = fetched_at
        if skipped:
            log.append("%d enregistrements ignorés (avis d'attribution ou champs essentiels manquants)" % skipped)
    except Exception as e:
        src["status"] = "erreur"
        src["error"] = str(e)[:400]
        print("ERREUR :", e, file=sys.stderr)
        print("Le fichier précédent est conservé (non écrasé).", file=sys.stderr)
        return 1

    # TED : une panne ici ne bloque jamais le BOAMP ; les avis TED déjà connus sont alors conservés
    ted = {"id": "ted", "name": "TED (portail européen)", "status": "actif", "last_success": None, "count": 0, "error": None}
    bilan["conserves"] = len(items)
    try:
        ted["count"] = ajouter_ted(items, fetch_ted(a.days), fetched_at, t0, procedures)
        ted["last_success"] = fetched_at
    except Exception as e:
        ted["status"], ted["error"] = "erreur", str(e)[:400]
        log.append("TED indisponible aujourd'hui")
        print("::warning::TED indisponible :", str(e)[:200], file=sys.stderr)

    # fusion avec l'existant : on garde les anciens marchés récemment vus, on marque les clos
    merged = dict(items)
    for it in old.get("items", []):
        if it["id"] in merged or old.get("meta", {}).get("schema") != SCHEMA or not it.get("cpv"):
            continue
        if it["id"].startswith("ted:") and it["procedure"] in procedures:
            continue  # paru entre-temps au BOAMP
        op = is_open(it, t0)
        vu = it.get("vu") or it.get("maj")
        stale = vu and (t0 - dt.datetime.strptime(vu, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)).days > 7
        if op is False and it.get("date_limite") and (t0 - dt.datetime.strptime(it["date_limite"][:10], "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)).days <= 14:
            merged[it["id"]] = it  # clos récemment : conservé pour l'historique, jamais affiché comme ouvert
        elif op and not stale:
            merged[it["id"]] = it
    for it in merged.values():
        op = is_open(it, t0)
        it["statut"] = "ouvert" if op else ("clos" if op is False else "inconnu")
    final = sorted(merged.values(), key=lambda x: (x["date_limite"] or "9999"), reverse=False)
    doc = {"meta": {"schema": SCHEMA, "generated_at": fetched_at, "test": False, "notes": log,
                    "filtre": {"regles": RULES_VERSION, "familles_cpv": CPV_FAMILIES, "recus": bilan["recus"], "conserves": bilan["conserves"], "rejets": bilan["rejets"], "doublons": bilan.get("doublons", 0)},
                    "sources": [src, ted] + [
                        {"id": s, "name": n, "status": "non_connecte", "last_success": None, "count": 0, "error": None}
                        for s, n in (("place", "PLACE"), ("aws", "AWS-Achat"),
                                     ("marches-securises", "Marchés sécurisés"), ("e-marchespublics", "e-marchespublics"))]},
           "items": final}
    tmp = a.out + ".tmp"
    json.dump(doc, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, a.out)
    base = os.path.splitext(a.out)[0]
    json.dump(rejets, open(base + "_rejets.json", "w", encoding="utf-8"), ensure_ascii=False, separators=(",", ":"))
    print("\nFILTRAGE TRAVAUX BTP : %d avis analysés -> %d conservés, %d rejetés, %d doublons écartés" % (bilan["recus"], bilan["conserves"], sum(bilan["rejets"].values()), bilan.get("doublons", 0)))
    for k, v in sorted(bilan["rejets"].items(), key=lambda x: -x[1]):
        print("   %-32s %d" % (k, v))
    nt = sum(1 for r in rejets if r["type_marche"] == "travaux")
    unc = bilan["rejets"].get("cpv_principal_non_confirme", 0)
    if diag:
        def _paths(o, p="", out=None):
            out = [] if out is None else out
            if isinstance(o, dict):
                for kk, vv in o.items():
                    _paths(vv, p + "." + kk, out)
            elif isinstance(o, list):
                for vv in o[:2]:
                    _paths(vv, p + "[]", out)
            elif len(out) < 400:
                out.append("%s = %s" % (p, str(o)[:60]))
            return out
        dg = [{"idweb": r.get(m["id"]), "famille": r.get("famille"), "type_marche": r.get("type_marche"),
               "chemins": _paths(parse_donnees(r.get(m["donnees"])))} for r in diag]
        json.dump(dg, open("diagnostic_cpv.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print("\n!! %d avis de travaux sans CPV principal lisible (format national). Merci d'envoyer aussi diagnostic_cpv.json." % unc)
    n_open = sum(1 for i in final if i["statut"] == "ouvert")
    print("OK : %d marchés (%d ouverts) écrits dans %s" % (len(final), n_open, a.out))
    for l in log:
        print("  note :", l)
    return 0

# ------------------------------------------------------------------ auto-test (faux serveur local)
def cmd_selftest(a):
    import threading, http.server, socketserver
    today = now_utc().date()
    mk = lambda i, lim, nat="Appel d'offres ouvert", dept="76", t="TRAVAUX": {
        "idweb": "26-%05d" % i, "objet": "Réhabilitation %d — lot maçonnerie" % i, "nomacheteur": "Commune de Test %d" % (i % 3),
        "dateparution": (today - dt.timedelta(days=3)).isoformat(), "datelimitereponse": lim,
        "code_departement": [dept], "nature_libelle": nat, "type_marche": t, "descripteur_libelle": ["Maçonnerie", "Rénovation"],
        "url_avis": "https://www.boamp.fr/avis/detail/26-%05d" % i,
        "donnees": json.dumps({"OBJET": {"CPV": {"PRINCIPAL": "45214200"}, "VAL_ESTIMEE_TOTALE": {"#text": "120000", "@currency": "EUR"}, "URL_PARTICIPATION": "https://profil.example/c/%d" % i,
                                         "LOT": [{"NUM_LOT": "1", "INTITULE": "Gros œuvre"}, {"NUM_LOT": "2", "INTITULE": "Couverture"}]}})}
    data = [mk(1, (today + dt.timedelta(days=20)).isoformat()),
            mk(2, (today + dt.timedelta(days=20)).isoformat()),             # même objet que 1 ? non : objet différent
            mk(3, (today + dt.timedelta(days=5)).isoformat(), nat="Avis d'attribution"),
            mk(4, None)]
    data[1]["objet"] = data[0]["objet"]; data[1]["nomacheteur"] = data[0]["nomacheteur"]; data[1]["idweb"] = "26-00099"  # doublon
    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *x): pass
        def do_GET(self):
            self.send_response(200); self.send_header("Content-Type", "application/json"); self.end_headers()
            self.wfile.write(json.dumps({"total_count": len(data), "results": data}).encode())
    srv = socketserver.TCPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    global BASE, TED_API
    BASE = "http://127.0.0.1:%d" % srv.server_address[1]
    TED_API = "http://127.0.0.1:1"  # TED en panne : la collecte du BOAMP doit réussir quand même
    global http_json
    vrai, http_json = http_json, lambda *x, **k: vrai(*x, **dict(k, delays=[]))
    out = "selftest_marches.json"
    a.out, a.days = out, 7
    if os.path.exists(out): os.remove(out)
    rc = cmd_collect(a)
    d = json.load(open(out, encoding="utf-8"))
    ids = [i["id"] for i in d["items"]]
    ok = rc == 0 and len(ids) == 2 and "boamp:26-00003" not in ids      # doublon et attribution écartés
    it = next(i for i in d["items"] if i["id"] == "boamp:26-00001")
    ok = ok and it["montant"] == 120000 and it["url_profil"] == "https://profil.example/c/1" and it["regions"] == ["Normandie"] and len(it["lots"]) == 2
    nolim = next(i for i in d["items"] if i["id"] == "boamp:26-00004")
    ok = ok and nolim["date_limite"] is None and nolim["statut"] == "inconnu"
    ok = ok and [x["status"] for x in d["meta"]["sources"] if x["id"] == "ted"] == ["erreur"]
    http_json = vrai
    lim = (today + dt.timedelta(days=20)).isoformat() + "+01:00"
    avis = lambda i, **k: dict({"publication-number": "%d-2026" % i, "publication-date": today.isoformat() + "+01:00", "procedure-identifier": "p%d" % i,
        "title-proc": {"fra": "Travaux de voirie %d" % i}, "buyer-name": {"fra": ["Ville %d" % i]}, "contract-nature-main-proc": "works",
        "main-classification-proc": ["45233140"], "deadline-receipt-tender-date-lot": [lim, lim], "deadline-receipt-tender-time-lot": ["14:00:00+01:00", "12:00:00+01:00"],
        "place-of-performance-subdiv-proc": ["FRD22"], "identifier-lot": ["LOT-0001", "LOT-0002"], "title-lot": {"fra": ["Voirie", "Réseaux"]},
        "estimated-value-lot": ["1000"], "estimated-value-cur-lot": ["EUR"]}, **k)
    base = {"boamp:x": {"titre": "Travaux de voirie 5", "acheteur": "Autre nom", "date_limite": lim[:10], "procedure": "p2"}}
    nb = ajouter_ted(base, [avis(1), avis(9, **{"procedure-identifier": "p1"}),                       # rectificatif plus ancien : ignoré
                            avis(2),                                                                 # déjà au BOAMP (procédure)
                            avis(3, **{"contract-nature-main-proc": "services"}),                    # pas des travaux
                            avis(4, **{"deadline-receipt-tender-date-lot": ["2020-01-01"], "deadline-receipt-tender-time-lot": []}),  # clos
                            avis(5)], iso(now_utc()), now_utc())                                     # déjà au BOAMP (objet + date)
    t = base.get("ted:p1") or {}
    ok = ok and nb == 1 and t.get("departements") == ["76"] and (t.get("date_limite") or "")[:10] == lim[:10] and t.get("descripteurs") == ["Voirie"] and t.get("url_avis", "").endswith("/1-2026") \
        and t.get("lots") == [{"num": "1", "intitule": "Voirie", "montant": None}, {"num": "2", "intitule": "Réseaux", "montant": None}]
    print("SELFTEST", "OK" if ok else "ÉCHEC", ids)
    for f in (out, "selftest_marches_rejets.json"):
        if os.path.exists(f): os.remove(f)
    return 0 if ok and cmd_regles(a) == 0 else 1

def cmd_regles(a):
    """Tests des règles de filtrage (exemples du cahier des charges + cas limites). Aucune annonce fictive n'est publiée."""
    def T(titre, typ, cpv, cn=None):
        return classify({"titre": titre, "type_marche": typ, "cpv": cpv, "_cn": cn})[0]
    cases = [
        ("Construction d'une école", "travaux", "45214200", True),
        ("Rénovation d'une mairie", "travaux", "45454000", True),
        ("Travaux de plomberie", "travaux", "45330000", True),
        ("Réfection d'une toiture", "travaux", "45261000", True),
        ("Travaux d'électricité", "travaux", "45310000", True),
        ("Travaux de voirie", "travaux", "45233140", True),
        ("Mission de maîtrise d'œuvre", "services", "71200000", False),
        ("Mission de maîtrise d'œuvre pour la rénovation d'une mairie", "travaux", "45454000", False),
        ("Fourniture de matériel électrique", "fournitures", "31680000", False),
        ("Nettoyage de locaux", "services", "90910000", False),
        ("Maintenance d'une chaudière", "services", "50720000", False),
        ("Maintenance d'une chaudière", "travaux", "45331100", False),
        ("Étude thermique", "services", "71314300", False),
        ("Travaux de rénovation y compris études d'exécution", "travaux", "45453000", True),   # prestation accessoire
        ("Travaux de gros œuvre", "travaux", None, False),                                      # CPV non confirmé
        ("Travaux de gros œuvre", "travaux", "71200000", False),                                # CPV principal hors division 45
        ("Location de grue avec opérateur", "travaux", "45500000", False),                      # famille désactivée
        ("Travaux de peinture", "travaux", "45440000", True),
        ("Travaux de peinture", "travaux", "45440000", False),
    ]
    cases[-1] = ("Travaux de peinture", "travaux", "45440000", True)
    ko = 0
    for titre, typ, cpv, att in cases:
        got = T(titre, typ, cpv)
        if got != att:
            ko += 1
            print("  ÉCHEC règle :", titre, typ, cpv, "attendu", att, "obtenu", got)
    print("RÈGLES", "OK (%d cas)" % len(cases) if not ko else "ÉCHEC (%d)" % ko)
    return 1 if ko else 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("inspect")
    c = sub.add_parser("collect"); c.add_argument("--days", type=int, default=75); c.add_argument("--out", default="marches.json")
    sub.add_parser("selftest")
    sub.add_parser("regles")
    a = p.parse_args()
    sys.exit({"inspect": cmd_inspect, "collect": cmd_collect, "selftest": cmd_selftest, "regles": cmd_regles}[a.cmd](a))

if __name__ == "__main__":
    main()
