import json, os, sys, datetime, urllib.request, urllib.error
URL = "https://arko-prospection.vercel.app/api/marches/nouveaux"
tok = os.environ["ARKONNECT_TOKEN"]
old_f, new_f = sys.argv[1], sys.argv[2]
try:
    # le numero de procedure evite de notifier deux fois un marche vu sur TED puis au BOAMP
    old = {v for m in json.load(open(old_f))["items"] for v in (m["id"], m.get("procedure")) if v}
except Exception as e:
    sys.exit("ancien marches.json illisible, envoi annule: %s" % type(e).__name__)
today = datetime.date.today().isoformat()
sel = [m for m in json.load(open(new_f))["items"]
       if m["id"] not in old and m.get("procedure") not in old
       and set(m.get("regions") or []) & {"Normandie", "Île-de-France"}
       and m.get("date_limite") and m["date_limite"][:10] >= today]
def post(ms):
    body = json.dumps({"genere_le": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                       "source": "BOAMP", "marches": ms}, ensure_ascii=False).encode()
    r = urllib.request.Request(URL, body, {"Content-Type": "application/json", "Authorization": "Bearer " + tok})
    try:
        with urllib.request.urlopen(r, timeout=60) as x:
            return x.status, x.read().decode()[:200]
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:200]
s, b = post([])
print("auth", s)
if s != 200: sys.exit("auth refusee")
print("a envoyer:", len(sel))
for i in range(0, len(sel), 100):
    lot = sel[i:i+100]
    s, b = post(lot)
    if s != 200: s, b = post(lot)
    print("lot", i//100+1, len(lot), s, b)
    if s != 200: sys.exit("echec lot")
