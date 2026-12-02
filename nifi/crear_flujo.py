"""Crea en NiFi 2.0 (vía su API REST) el flujo de limpieza de reacciones de la EP3 (T1):

    GetMongo (Results Per FlowFile: 5000)
      -> QueryRecord (SELECT DISTINCT usuario_id, publicacion_id, tipo_reaccion, fecha)
      -> PutMongoRecord (contentflow.reacciones_limpias)

Todo queda dentro del Process Group «EP3 - Limpieza de reacciones», con sus Controller
Services (MongoDBControllerService, JsonTreeReader y JsonRecordSetWriter), y al final se
descarga la definición del flujo en nifi/flujo_limpieza_reacciones.json
(equivale a «Download flow definition» en la UI; NiFi no exporta contraseñas).

El mismo flujo se puede armar a mano en la UI (ver README). Este script solo evita clics.

Variables de entorno:
  NIFI_PASSWORD   clave del usuario admin de NiFi (la del docker-compose)
  MONGO_HOST      host del cluster, p. ej. cluster0.xxxxx.mongodb.net
  MONGO_USER      usuario de Atlas con readWrite sobre contentflow
  MONGO_PASSWORD  su clave (se envía solo a NiFi, que la guarda cifrada)
Uso:  python3 nifi/crear_flujo.py
"""
import json, os, ssl, sys, time, urllib.request
from pathlib import Path

BASE = os.environ.get("NIFI_URL", "https://localhost:8443/nifi-api")
CTX = ssl._create_unverified_context()  # certificado autofirmado de NiFi local
SALIDA = Path(__file__).resolve().parent / "flujo_limpieza_reacciones.json"
NOMBRE_PG = "EP3 - Limpieza de reacciones"
SQL = "SELECT DISTINCT usuario_id, publicacion_id, tipo_reaccion, fecha FROM FLOWFILE"
TOKEN = None


def api(metodo, ruta, cuerpo=None, crudo=False, form=None):
    datos, cab = None, {}
    if TOKEN:
        cab["Authorization"] = f"Bearer {TOKEN}"
    if form is not None:
        datos = urllib.parse.urlencode(form).encode()
        cab["Content-Type"] = "application/x-www-form-urlencoded"
    elif cuerpo is not None:
        datos = json.dumps(cuerpo).encode()
        cab["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + ruta, data=datos, headers=cab, method=metodo)
    try:
        with urllib.request.urlopen(req, context=CTX, timeout=60) as r:
            txt = r.read().decode()
    except urllib.error.HTTPError as e:
        sys.exit(f"HTTP {e.code} en {metodo} {ruta}: {e.read().decode()[:600]}")
    return txt if crudo else (json.loads(txt) if txt else {})


def rev(ent):
    return {"version": ent["revision"]["version"], "clientId": "ep3"}


def tipo_disponible(lista, sufijo):
    for t in lista:
        if t["type"].endswith(sufijo):
            return {"type": t["type"], "bundle": t["bundle"]}
    sys.exit(f"No encontré el tipo {sufijo} en esta instalación de NiFi")


def nombre_prop(descriptores, *candidatos):
    """NiFi 2 renombró varias propiedades; busca por nombre interno o nombre visible."""
    for c in candidatos:
        for k, d in descriptores.items():
            if c.lower() in (k.lower(), d.get("displayName", "").lower()):
                return k
    sys.exit(f"Propiedad no encontrada: {candidatos} — disponibles: {list(descriptores)}")


def crear_servicio(pg, tipos, sufijo, nombre, props):
    s = api("POST", f"/process-groups/{pg}/controller-services",
            {"revision": {"version": 0, "clientId": "ep3"},
             "component": {**tipo_disponible(tipos, sufijo), "name": nombre}})
    desc = s["component"]["descriptors"]
    valores = {nombre_prop(desc, *k if isinstance(k, tuple) else (k,)): v for k, v in props.items()}
    s = api("PUT", f"/controller-services/{s['id']}",
            {"revision": rev(s), "component": {"id": s["id"], "properties": valores}})
    return s


def habilitar(servicio):
    s = api("GET", f"/controller-services/{servicio['id']}")
    api("PUT", f"/controller-services/{s['id']}/run-status",
        {"revision": rev(s), "state": "ENABLED"})
    for _ in range(60):
        s = api("GET", f"/controller-services/{s['id']}")
        if s["component"]["state"] == "ENABLED":
            return s
        time.sleep(1)
    sys.exit(f"No se pudo habilitar {s['component']['name']}: {s['component'].get('validationErrors')}")


def crear_procesador(pg, tipos, sufijo, nombre, x, y, props, terminar, horario=None):
    p = api("POST", f"/process-groups/{pg}/processors",
            {"revision": {"version": 0, "clientId": "ep3"},
             "component": {**tipo_disponible(tipos, sufijo), "name": nombre,
                           "position": {"x": x, "y": y}}})
    desc = p["component"]["config"]["descriptors"]
    valores = {}
    for k, v in props.items():
        if isinstance(k, str) and k.startswith("+"):
            valores[k[1:]] = v  # propiedad dinámica (QueryRecord)
        else:
            valores[nombre_prop(desc, *k if isinstance(k, tuple) else (k,))] = v
    cfg = {"properties": valores, "autoTerminatedRelationships": terminar}
    if horario:
        cfg.update({"schedulingStrategy": "TIMER_DRIVEN", "schedulingPeriod": horario})
    return api("PUT", f"/processors/{p['id']}",
               {"revision": rev(p), "component": {"id": p["id"], "config": cfg}})


def conectar(pg, origen, destino, relaciones, tipo_dest="PROCESSOR", nombre=""):
    return api("POST", f"/process-groups/{pg}/connections",
               {"revision": {"version": 0, "clientId": "ep3"},
                "component": {"name": nombre,
                              "source": {"id": origen["id"], "groupId": pg, "type": "PROCESSOR"},
                              "destination": {"id": destino["id"], "groupId": pg, "type": tipo_dest},
                              "selectedRelationships": relaciones}})


def main():
    global TOKEN
    for _ in range(90):  # NiFi tarda 1-3 minutos en arrancar
        try:
            TOKEN = api("POST", "/access/token", crudo=True,
                        form={"username": "admin", "password": os.environ["NIFI_PASSWORD"]})
            break
        except SystemExit:
            time.sleep(4)
        except Exception:
            time.sleep(4)
    if not TOKEN:
        sys.exit("NiFi no respondió")
    raiz = api("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]

    # Si ya existe el grupo (re-ejecución), se exporta el existente sin duplicarlo.
    grupos = api("GET", f"/process-groups/{raiz}/process-groups")["processGroups"]
    pg = next((g["id"] for g in grupos if g["component"]["name"] == NOMBRE_PG), None)
    if pg is None:
        pg = api("POST", f"/process-groups/{raiz}/process-groups",
                 {"revision": {"version": 0, "clientId": "ep3"},
                  "component": {"name": NOMBRE_PG, "position": {"x": 0, "y": 0},
                                "comments": "EP3 BDY0101 Forma A · T1: elimina reacciones duplicadas "
                                            "de contentflow.reacciones y escribe contentflow.reacciones_limpias"}})["id"]
        servicios_t = api("GET", "/flow/controller-service-types")["controllerServiceTypes"]
        procesos_t = api("GET", "/flow/processor-types")["processorTypes"]

        mongo = crear_servicio(pg, servicios_t, ".MongoDBControllerService", "Atlas ContentFlow", {
            ("Mongo URI", "mongo-uri"): f"mongodb+srv://{os.environ['MONGO_HOST']}/",
            ("Database User", "Database User"): os.environ["MONGO_USER"],
            ("Password",): os.environ["MONGO_PASSWORD"],
        })
        lector = crear_servicio(pg, servicios_t, ".JsonTreeReader", "JsonTreeReader", {})
        escritor = crear_servicio(pg, servicios_t, ".JsonRecordSetWriter", "JsonRecordSetWriter", {
            ("Output Grouping", "output-grouping"): "output-array",
        })
        for s in (mongo, lector, escritor):
            habilitar(s)

        get = crear_procesador(pg, procesos_t, ".GetMongo", "GetMongo - reacciones", 0, 0, {
            ("Client Service", "mongo-client-service"): mongo["id"],
            ("Mongo Database Name",): "contentflow",
            ("Mongo Collection Name",): "reacciones",
            ("Results Per FlowFile", "results-per-flowfile"): "5000",
            ("JSON Type", "json-type"): "Standard",
            ("Query",): "{}",
        }, terminar=["failure", "original"], horario="1 day")
        qr = crear_procesador(pg, procesos_t, ".QueryRecord", "QueryRecord - SELECT DISTINCT", 0, 260, {
            ("Record Reader",): lector["id"],
            ("Record Writer",): escritor["id"],
            "+reacciones_distintas": SQL,
        }, terminar=["original"])
        put = crear_procesador(pg, procesos_t, ".PutMongoRecord", "PutMongoRecord - reacciones_limpias", 0, 520, {
            ("Client Service", "mongo-client-service"): mongo["id"],
            ("Mongo Database Name",): "contentflow",
            ("Mongo Collection Name",): "reacciones_limpias",
            ("Record Reader",): lector["id"],
        }, terminar=["success"])
        embudo = api("POST", f"/process-groups/{pg}/funnels",
                     {"revision": {"version": 0, "clientId": "ep3"},
                      "component": {"position": {"x": 600, "y": 360}}})
        conectar(pg, get, qr, ["success"])
        conectar(pg, qr, put, ["reacciones_distintas"])
        conectar(pg, qr, embudo, ["failure"], "FUNNEL", "errores QueryRecord")
        conectar(pg, put, embudo, ["failure"], "FUNNEL", "errores PutMongoRecord")
        print(f"Process Group creado: {pg}")
    else:
        print(f"Process Group ya existía: {pg}")

    definicion = api("GET", f"/process-groups/{pg}/download", crudo=True)
    SALIDA.write_text(json.dumps(json.loads(definicion), indent=2, ensure_ascii=False) + "\n")
    print(f"Definición exportada en {SALIDA}")


if __name__ == "__main__":
    import urllib.parse  # noqa: E402
    main()
