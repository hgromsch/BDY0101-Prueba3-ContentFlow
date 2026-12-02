# ContentFlow · Explotación de datos NoSQL para el análisis organizacional

**BDY0101 Bases de Datos No Relacionales · Evaluación Parcial N°3 · Forma A** (MongoDB Atlas, Apache NiFi y Atlas Charts)
Autor: **Heinrich Werner Gromsch Sanz** (trabajo individual) · Duoc UC · diciembre 2026

Pipeline completo: archivos JSON → base `contentflow` en MongoDB Atlas → limpieza con **Apache NiFi** →
`actualizar.js` (aggregation pipelines) → base `contentflow_analitica` → dashboard **«ContentFlow – Panel de interacción»** en **Atlas Charts**.

![Arquitectura](capturas/diagrama_arquitectura.png)

## Contenido del repositorio

| Ruta | Qué es |
|---|---|
| `docker-compose.yml` | Apache NiFi 2.0.0 local (https://localhost:8443/nifi) |
| `datos/` | Anexo `AnexoForma_A.zip` descomprimido: 5 JSON + `cargar.js` del enunciado |
| `nifi/flujo_limpieza_reacciones.json` | **Flujo de NiFi exportado** (*Download flow definition*): GetMongo → QueryRecord → PutMongoRecord |
| `nifi/crear_flujo.py` | Crea el mismo flujo por la API REST de NiFi (alternativa a armarlo con clics) |
| `nifi/ejecutar_flujo.py` | Start de QueryRecord/PutMongoRecord + *Run Once* de GetMongo, y espera a que terminen las colas |
| `scripts/actualizar.js` | **Script de mongosh** que construye las 3 colecciones analíticas (re-ejecutable) |
| `scripts/verificar.js` | Comprueba cantidades, campos, tipos y reglas de las 4 colecciones generadas |
| `scripts/agregar_reacciones.js` | Evidencia de automatización: agrega 20 reacciones de prueba (2 duplicadas) |
| `scripts/vaciar_reacciones_limpias.js` | Vacía `reacciones_limpias` antes de repetir la limpieza en NiFi |
| `evidencias/` | Salidas reales de terminal de cada paso (texto) |
| `capturas/` | Capturas de NiFi, Atlas Charts (antes/después, filtro, actualización automática) y de las salidas |
| `informe/` | Informe técnico en PDF (11 páginas) |

> No hay contraseñas ni cadenas de conexión con credenciales en el repositorio. Se usan variables de entorno en un `.env` local (ver `.env.example`), que está en `.gitignore`. NiFi no exporta la contraseña del Controller Service.

## Requisitos

- Docker Desktop (con al menos 4 GB de RAM para NiFi).
- Un cluster de MongoDB Atlas (M0 sirve) con tu IP en *Network Access* y un usuario con lectura y escritura sobre `contentflow` y `contentflow_analitica`.
- Python 3 (solo si se quieren usar los scripts de `nifi/`).

## Pasos

### 1. Cargar los datos en Atlas (base `contentflow`)

```bash
docker run --rm -it -v "$(pwd)/datos:/datos" mongo:8.0 \
  mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /datos/cargar.js
```
Resultado esperado: `usuarios 300 · publicaciones 600 · reacciones 4840 · comentarios 1600 · campanas 12`.
(En Windows PowerShell: `-v "${PWD}/datos:/datos"`.)

### 2. Limpieza de reacciones con Apache NiFi (T1)

```bash
cp .env.example .env          # define NIFI_PASSWORD (mínimo 12 caracteres)
docker compose up -d          # NiFi tarda 1-3 minutos en arrancar
```
Abrir https://localhost:8443/nifi (certificado autofirmado), entrar con `admin` y la clave del `.env`, y
**importar el flujo**: arrastrar un *Process Group* al canvas → ícono de subir → `nifi/flujo_limpieza_reacciones.json`.
Luego, en *Controller Services* del grupo, completar en **MongoDBControllerService** el host de Atlas, el usuario y su contraseña, y habilitar los 3 servicios.

| Processor | Configuración clave |
|---|---|
| GetMongo | `contentflow.reacciones`, Query `{}`, **Results Per FlowFile: 5000**, JSON Type Standard, Run Schedule 1 day |
| QueryRecord | Reader JsonTreeReader, Writer JsonRecordSetWriter, propiedad `reacciones_distintas` = `SELECT DISTINCT usuario_id, publicacion_id, tipo_reaccion, fecha FROM FLOWFILE` |
| PutMongoRecord | `contentflow.reacciones_limpias`, Reader JsonTreeReader |

Ejecutar: Start en QueryRecord y PutMongoRecord, y **Run Once** en GetMongo. Resultado: `reacciones_limpias` = **4.800** (se eliminan 40 duplicados exactos).

Alternativa sin clics (mismo resultado):
```bash
export NIFI_PASSWORD=... MONGO_HOST=<TU-HOST-ATLAS> MONGO_USER=<usuario> MONGO_PASSWORD=...
python3 nifi/crear_flujo.py      # crea el Process Group y exporta la definición
python3 nifi/ejecutar_flujo.py   # Run Once
```

### 3. Construir las colecciones analíticas (`actualizar.js`)

```bash
docker run --rm -it -v "$(pwd)/scripts:/scripts" mongo:8.0 \
  mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /scripts/actualizar.js
```
Crea en `contentflow_analitica`: `interacciones_publicacion` (600), `actividad_usuario` (300) y `cumplimiento_campanas` (12), e imprime los 4 KPIs. Se puede re-ejecutar cuantas veces se quiera: cada colección se **reemplaza** con `$out`, sin duplicar.

> **Nota Atlas M0:** en el tier gratuito, un `$out` hacia *otra* base (`{$out: {db: "contentflow_analitica", ...}}`) cierra la conexión (probado). Por eso cada colección se calcula en `contentflow`, se escribe con `$merge` en una colección temporal `_tmp_<nombre>` de `contentflow_analitica` y un segundo pipeline termina en `$out` sobre la colección final. La temporal se elimina al final.

Verificación: `mongosh "<URI>" --file scripts/verificar.js`.

### 4. Dashboard en Atlas Charts

Dashboard **«ContentFlow – Panel de interacción»**, solo con colecciones de `contentflow_analitica`:

| ID | Gráfico | Colección | Configuración |
|---|---|---|---|
| K1 | Interacciones por publicación (meta ≥ 10) · Number | interacciones_publicacion | mean(interacciones) |
| K2 | Usuarios activos % (meta ≥ 90%) · Number | actividad_usuario | query: % de usuarios con interacciones > 0 |
| K3 | Campañas cumplidas % (meta ≥ 50%) · Number | cumplimiento_campanas | query: % con estado «Cumplida» |
| K4 | Usuarios de alta actividad % (meta ≥ 10%) · Number | actividad_usuario | query: % con segmento «Alto» |
| V1 | Interacciones promedio por categoría · Column | interacciones_publicacion | X categoria · Y mean(interacciones) |
| V2 | Interacciones promedio por hora · Line | interacciones_publicacion | X hora · Y mean(interacciones) |
| V3 | Top 10 usuarios más activos · Table | actividad_usuario | query `$sort`+`$limit 10`; nombre, pais, segmento, interacciones desc. |
| V4 | Usuarios por país y segmento · Stacked Column | actividad_usuario | X pais · Y count(_id) · Series segmento |
| V5 | Cumplimiento de campañas % · Column | cumplimiento_campanas | X nombre · Y cumplimiento_reacciones y cumplimiento_comentarios |

Los KPIs tienen formato condicional (verde si cumplen la meta, rojo si no), hay un **filtro de dashboard por `categoria`** y la **actualización automática** está activa (4 horas: es el mínimo del plan gratuito de Charts).

### 5. Evidencia de automatización

```bash
mongosh "<URI>" --file scripts/agregar_reacciones.js         # +20 reacciones (2 duplicadas)
mongosh "<URI>" --file scripts/vaciar_reacciones_limpias.js  # vacía reacciones_limpias
python3 nifi/ejecutar_flujo.py                               # o Run Once en la UI → 4.818
mongosh "<URI>" --file scripts/actualizar.js                 # recalcula las 3 colecciones
```

| KPI | Meta | Antes | Después |
|---|---|---|---|
| K1 Interacciones por publicación | ≥ 10 | 10,61 ✅ | 10,64 ✅ |
| K2 Usuarios activos | ≥ 90 % | 86,3 % ❌ | 89,3 % ❌ |
| K3 Campañas cumplidas | ≥ 50 % | 16,7 % ❌ | 25,0 % ❌ |
| K4 Usuarios de alta actividad | ≥ 10 % | 14,3 % ✅ | 14,3 % ✅ |

Capturas: `capturas/dashboard_antes.png` y `capturas/dashboard_despues_editor.png`.

## Resultados (datos originales)

- **P1** Usuarios más activos: Sofía Castro (382 interacciones), Emilio Castillo (292), Cristóbal Torres (269), Martín Espinoza (242). El top 10 concentra el 24,9 % de las interacciones.
- **P2** Categorías: Deportes 13,41 y Tecnología 12,08 interacciones promedio por publicación; Cultura la más baja (7,35).
- **P3** Horario: el mejor tramo es de 19:00 a 22:59 (máximo a las 21 h, 16,8); los promedios más bajos están a las 0, 5 y 16 h (6,4–7,0).
- **P4** Audiencia: 6 países; Chile tiene más usuarios (90) y más usuarios «Alto» (19); Colombia tiene la mayor proporción de inactivos (18,9 %).
- **P5** Campañas: 2 cumplidas (Festival de Cultura, Gamers Unidos), 4 parciales y 6 no cumplidas.
