"""Ejecuta una vez el flujo «EP3 - Limpieza de reacciones» en NiFi (equivale, en la UI, a
Start en QueryRecord y PutMongoRecord + «Run Once» en GetMongo) y espera a que las colas
queden vacías. Muestra los FlowFiles y registros que pasaron por cada processor.

Antes de re-ejecutarlo hay que vaciar contentflow.reacciones_limpias
(scripts/vaciar_reacciones_limpias.js); si no, PutMongoRecord volvería a insertar todo.
Uso:  NIFI_PASSWORD=... python3 nifi/ejecutar_flujo.py
"""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import crear_flujo as nf  # reutiliza el cliente de la API


def main():
    import urllib.parse  # noqa: F401  (lo usa nf.api para el login)
    nf.TOKEN = nf.api("POST", "/access/token", crudo=True,
                      form={"username": "admin", "password": os.environ["NIFI_PASSWORD"]})
    raiz = nf.api("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    grupos = nf.api("GET", f"/process-groups/{raiz}/process-groups")["processGroups"]
    pg = next(g["id"] for g in grupos if g["component"]["name"] == nf.NOMBRE_PG)
    procs = {p["component"]["name"]: p for p in nf.api("GET", f"/process-groups/{pg}/processors")["processors"]}
    get = next(p for n, p in procs.items() if n.startswith("GetMongo"))

    for n, p in procs.items():
        if p is get or p["component"]["state"] == "RUNNING":
            continue
        nf.api("PUT", f"/processors/{p['id']}/run-status", {"revision": nf.rev(p), "state": "RUNNING"})
        print(f"Start: {n}")
    get = nf.api("GET", f"/processors/{get['id']}")
    if get["component"]["state"] == "RUNNING":
        sys.exit("GetMongo está en RUNNING: detenlo para usar Run Once")
    nf.api("PUT", f"/processors/{get['id']}/run-status", {"revision": nf.rev(get), "state": "RUN_ONCE"})
    print("Run Once: GetMongo - reacciones")

    t0 = time.time()
    time.sleep(5)
    while time.time() - t0 < 300:
        estado = nf.api("GET", f"/flow/process-groups/{pg}/status")["processGroupStatus"]["aggregateSnapshot"]
        activos = sum(p["processorStatusSnapshot"]["activeThreadCount"] for p in estado["processorStatusSnapshots"])
        en_cola = estado["flowFilesQueued"]
        if activos == 0 and en_cola == 0:
            break
        time.sleep(3)
    estado = nf.api("GET", f"/flow/process-groups/{pg}/status")["processGroupStatus"]["aggregateSnapshot"]
    for p in sorted(estado["processorStatusSnapshots"], key=lambda s: s["processorStatusSnapshot"]["name"]):
        s = p["processorStatusSnapshot"]
        print(f"  {s['name']:<38} in={s['flowFilesIn']:>3} FF  out={s['flowFilesOut']:>3} FF  "
              f"leído={s['bytesRead']:>8} B  escrito={s['bytesWritten']:>8} B")
    for c in estado["connectionStatusSnapshots"]:
        s = c["connectionStatusSnapshot"]
        print(f"  cola {s['sourceName']} -> {s['destinationName']}: en cola {s['flowFilesQueued']}")
    print(f"Terminado en {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
