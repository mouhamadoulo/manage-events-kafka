# -*- coding: utf-8 -*-
"""P11-T7 — experience de panne : couper le broker 60 s, observer les six services.

Usage (les six services lances, l'infra docker debout, un SKU en stock) :

    python -I infra/experiments/p11t7-panne-broker.py journal.json

Ce que l'experience etablit, et pourquoi elle est ecrite ainsi.

1. LE SKU DOIT AVOIR DU STOCK. La premiere passe a tourne sur `SKU-1`, epuise par les
   experiences precedentes (`available=0`) : la commande de reference est sortie en
   `CANCELLED`, donc impossible de distinguer « annulee par la coupure » de « annulee faute
   de stock ». Un banc dont le temoin echoue ne mesure rien.

2. SONDER LA SANTE COUTE CHER PENDANT LA PANNE. Chaque appel a `/actuator/health` attend le
   delai de la sonde du broker (2 s), et il y en a trois par service : une passe sur les six
   coute ~35 s broker arrete. La premiere passe sondait les six dans la boucle de coupure,
   donc la boucle ne tournait que deux fois en 60 s, n'a poste qu'une des quatre commandes
   prevues, et la « coupure de 60 s » a dure 82 s. Ici seuls deux services sont sondes
   pendant la coupure, et la duree est mesuree, pas supposee.

3. LES COMPTEURS VIENNENT DE LA BASE ET DU BROKER, pas des metriques : `up` reste a 1 pour
   les six pendant toute la panne (le service repond en HTTP, c'est Kafka qui est mort) et
   les jauges de retard cote client ne disent rien d'utile (cf. P11-T3).
"""
import json, subprocess, sys, time, urllib.error, urllib.parse, urllib.request

SERVICES = {"order": 8091, "payment": 8092, "inventory": 8093,
            "shipping": 8094, "notification": 8095, "analytics": 8096}
SKU = "SKU-P6T2"
T0 = time.time()
JOURNAL = []


def t():
    return time.time() - T0


def note(evt, **kw):
    l = dict(t=round(t(), 1), evt=evt, **kw)
    JOURNAL.append(l)
    print(json.dumps(l, ensure_ascii=False), flush=True)


def http(url, methode="GET", corps=None, timeout=8):
    d0 = time.time()
    req = urllib.request.Request(url, method=methode)
    data = None
    if corps is not None:
        data = json.dumps(corps).encode()
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, data, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode() or "{}"), (time.time() - d0) * 1000
    except urllib.error.HTTPError as e:
        try:
            c = json.loads(e.read().decode() or "{}")
        except Exception:
            c = {}
        return e.code, c, (time.time() - d0) * 1000
    except Exception as e:
        return None, {"exception": type(e).__name__}, (time.time() - d0) * 1000


def sql(base, r):
    p = subprocess.run(["docker", "exec", "postgres", "psql", "-U", "eda", "-d", base, "-tAF,", "-c", r],
                       capture_output=True, text=True)
    return [l for l in p.stdout.strip().splitlines() if l]


def sante(noms):
    e = {}
    for nom in noms:
        port = SERVICES[nom]
        c, d, ms = http(f"http://127.0.0.1:{port}/actuator/health", timeout=12)
        cl, _, msl = http(f"http://127.0.0.1:{port}/actuator/health/liveness", timeout=12)
        cr, _, msr = http(f"http://127.0.0.1:{port}/actuator/health/readiness", timeout=12)
        comp = {k: v.get("status") for k, v in (d.get("components") or {}).items()
                if k in ("kafkaBroker", "consumerLag", "outbox")}
        e[nom] = {"global": d.get("status"), "live": f"{cl}/{round(msl)}ms",
                  "ready": f"{cr}/{round(msr)}ms", **comp}
    return e


def outbox():
    r = sql("orders", "select count(*) filter (where published_at is null and quarantined_at is null),"
                      " count(*) filter (where quarantined_at is not null),"
                      " coalesce(max(attempts) filter (where published_at is null), 0) from outbox")
    a, b, c = r[0].split(",")
    return {"pending": int(a), "quarantined": int(b), "maxAttempts": int(c)}


def commande(client):
    return http("http://127.0.0.1:8091/orders", "POST",
                {"customerId": client, "currency": "EUR",
                 "lines": [{"sku": SKU, "quantity": 1, "unitPrice": "19.90"}]}, timeout=12)


def statuts():
    return dict(l.split(",") for l in sql(
        "orders", "select customer_id, status from orders where customer_id like 'cust-p11t7b%' order by 1"))


def prom(q):
    c, d, _ = http("http://127.0.0.1:9090/api/v1/query?query=" + urllib.parse.quote(q))
    return None if c != 200 else d["data"]["result"]


# ---------- phase 0 ----------
note("phase", nom="0-reference", sku=SKU)
c, d, ms = commande("cust-p11t7b-ref")
note("commande", client="cust-p11t7b-ref", http=c, ms=round(ms), orderId=d.get("orderId"))
for _ in range(10):
    time.sleep(3)
    st = statuts()
    if st.get("cust-p11t7b-ref") in ("COMPLETED", "CANCELLED"):
        break
note("statuts", **statuts())
note("outbox", **outbox())
note("sante_reference", **{k: v["global"] for k, v in sante(list(SERVICES)).items()})

# ---------- phase 1 : coupure de 60 s exactement ----------
subprocess.run(["docker", "stop", "kafka"], capture_output=True)
TC = t()
note("phase", nom="1-broker-arrete")
c, d, ms = commande("cust-p11t7b-down")
note("commande", client="cust-p11t7b-down", http=c, ms=round(ms), orderId=d.get("orderId"),
     commentaire="pendant la coupure")
while t() - TC < 60:
    reste = 60 - (t() - TC)
    note("outbox", depuis_coupure=round(t() - TC, 1), **outbox())
    if reste > 30:
        note("sante", depuis_coupure=round(t() - TC, 1), **sante(["order", "payment"]))
        lag = prom("kafka_consumer_fetch_manager_records_lag")
        up = prom("up{job='eda-services'}")
        note("prometheus", series_lag=None if lag is None else len(lag),
             up=None if up is None else sorted(r["value"][1] for r in up))
        al = prom("ALERTS{alertstate='firing'}")
        note("alertes", noms=None if al is None else sorted({r["metric"]["alertname"] for r in al}))
    time.sleep(max(1.0, min(8.0, 60 - (t() - TC))))
note("duree_coupure_reelle", s=round(t() - TC, 1))

# ---------- phase 2 : reprise ----------
subprocess.run(["docker", "start", "kafka"], capture_output=True)
TR = t()
note("phase", nom="2-broker-relance")
ready = {}
while t() - TR < 200:
    e = sante(list(SERVICES))
    for nom, v in e.items():
        if nom not in ready and v["ready"].startswith("200"):
            ready[nom] = round(t() - TR, 1)
    note("sante", depuis_reprise=round(t() - TR, 1),
         **{k: v["global"] + " ready" + v["ready"] for k, v in e.items()})
    o = outbox()
    st = statuts()
    note("outbox", depuis_reprise=round(t() - TR, 1), **o)
    note("statuts", depuis_reprise=round(t() - TR, 1), **st)
    if len(ready) == 6 and len(st) == 2 and all(v in ("COMPLETED", "CANCELLED") for v in st.values()):
        note("convergence", t_apres_reprise=round(t() - TR, 1))
        break
    time.sleep(5)
note("readiness_revenue", **ready)
note("final_statuts", **statuts())
note("final_outbox", **outbox())
note("lignes_outbox_du_test", lignes=sql(
    "orders", "select o.id||' '||ord.customer_id||' '||o.event_type||' att='||o.attempts"
              "||' publie='||(o.published_at is not null)||' quarantaine='||(o.quarantined_at is not null)"
              " from outbox o join orders ord on ord.order_id=o.aggregate_id"
              " where ord.customer_id like 'cust-p11t7b%' order by o.id"))
json.dump(JOURNAL, open(sys.argv[1], "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("FIN")
