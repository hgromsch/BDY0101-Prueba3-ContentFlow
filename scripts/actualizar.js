// =============================================================================
// actualizar.js — EP3 BDY0101 Forma A (ContentFlow)
// Autor: Heinrich Werner Gromsch Sanz
//
// Construye, con aggregation pipelines terminados en $out, las tres colecciones
// de la base "contentflow_analitica" que alimentan el dashboard de Atlas Charts:
//   1) interacciones_publicacion  (una por publicación, 600)
//   2) actividad_usuario          (una por usuario, 300)
//   3) cumplimiento_campanas      (una por campaña, 12)
//
// Re-ejecutable: $out reemplaza la colección destino completa (escribe en una
// colección temporal y la renombra al final), por lo que nunca duplica datos.
//
// Nota sobre Atlas M0: en el tier gratuito, un $out hacia OTRA base
// ({$out: {db: "contentflow_analitica", ...}}) cierra la conexión (probado en
// Cluster-BDNR-Prueba1, MongoDB 8.0). Por eso cada colección se construye en dos
// pipelines: (1) el cálculo en "contentflow" termina en $merge hacia una colección
// temporal _tmp_<nombre> de contentflow_analitica (vaciada antes), y (2) un pipeline
// dentro de contentflow_analitica termina en $out sobre la colección final, que queda
// reemplazada de una vez. La temporal se borra al final.
//
// Origen: base "contentflow" (cargada con datos/cargar.js) + la colección
// "reacciones_limpias" que escribe el flujo de Apache NiFi (T1).
//
// Uso (sin dejar la contraseña escrita; mongosh la pide):
//   docker run --rm -it -v "$(pwd)/scripts:/scripts" mongo:8.0 \
//     mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /scripts/actualizar.js
//
// Transformaciones (ver informe, sección 4):
//   T2 excluir comentarios vacíos   T3 normalizar el país
//   T4 texto -> fecha ($toDate)     T5 cruzar colecciones ($lookup)
//   T6 calcular interacciones, segmento, cumplimiento y estado
// =============================================================================

const ORIGEN = "contentflow";
const DESTINO = "contentflow_analitica";
const src = db.getSiblingDB(ORIGEN);
const dst = db.getSiblingDB(DESTINO);

const inicio = new Date();
print(`actualizar.js · inicio ${inicio.toISOString()}`);

// --- Verificación previa: la limpieza de NiFi debe haber corrido -------------
const nLimpias = src.reacciones_limpias.countDocuments();
if (nLimpias === 0) {
  throw new Error("contentflow.reacciones_limpias está vacía: ejecuta primero el flujo de NiFi (T1).");
}
print(`Origen: reacciones=${src.reacciones.countDocuments()} · reacciones_limpias=${nLimpias} · ` +
      `comentarios=${src.comentarios.countDocuments()} · publicaciones=${src.publicaciones.countDocuments()} · ` +
      `usuarios=${src.usuarios.countDocuments()} · campanas=${src.campanas.countDocuments()}`);

// Índices de apoyo para los $lookup (createIndex es idempotente: no duplica).
src.reacciones_limpias.createIndex({ publicacion_id: 1 });
src.reacciones_limpias.createIndex({ usuario_id: 1 });
src.comentarios.createIndex({ publicacion_id: 1 });
src.comentarios.createIndex({ usuario_id: 1 });
src.publicaciones.createIndex({ usuario_id: 1 });

// T2: un comentario "con texto" es el que, sin espacios en los extremos, no queda vacío.
const comentarioConTexto = {
  $gt: [{ $strLenCP: { $trim: { input: { $ifNull: ["$comentario", ""] } } } }, 0]
};

// Construye <destino> con el pipeline dado (ver nota sobre Atlas M0 al inicio).
function construir(origen, pipeline, destino) {
  const tmp = `_tmp_${destino}`;
  dst.getCollection(tmp).drop();
  src.getCollection(origen).aggregate([
    ...pipeline,
    { $merge: { into: { db: DESTINO, coll: tmp }, whenMatched: "replace", whenNotMatched: "insert" } }
  ]);
  dst.getCollection(tmp).aggregate([{ $out: destino }]);   // reemplazo completo, sin duplicar
  dst.getCollection(tmp).drop();
  print(`${destino}: ${dst.getCollection(destino).countDocuments()} documentos`);
}

// Subpipeline reutilizable: cuenta documentos de una colección donde <campo> = $$id.
const contar = (campo, filtroExtra) => [
  { $match: { $expr: filtroExtra ? { $and: [{ $eq: [`$${campo}`, "$$id"] }, filtroExtra] }
                                 : { $eq: [`$${campo}`, "$$id"] } } },
  { $count: "n" }
];
const primero = (arr) => ({ $ifNull: [{ $first: `$${arr}.n` }, 0] });

// -----------------------------------------------------------------------------
// 1) interacciones_publicacion
// -----------------------------------------------------------------------------
construir("publicaciones", [
  // T4: la fecha viene como texto ISO sin zona ("2025-01-12T10:48:38"); $toDate la
  // interpreta en UTC, así que la hora extraída es la misma hora escrita en el dato.
  { $set: { fecha_publicacion: { $toDate: "$fecha_publicacion" } } },
  // T5: cruce con reacciones_limpias (T1, NiFi) y con comentarios (T2: solo con texto).
  { $lookup: { from: "reacciones_limpias", let: { id: "$_id" },
               pipeline: contar("publicacion_id"), as: "_r" } },
  { $lookup: { from: "comentarios", let: { id: "$_id" },
               pipeline: contar("publicacion_id", comentarioConTexto), as: "_c" } },
  // T6: interacciones = reacciones + comentarios.
  { $project: {
      _id: 1,
      categoria: 1,
      tipo: 1,
      fecha_publicacion: 1,
      hora: { $hour: "$fecha_publicacion" },
      reacciones: primero("_r"),
      comentarios: primero("_c")
  } },
  { $set: { interacciones: { $add: ["$reacciones", "$comentarios"] } } },
], "interacciones_publicacion");

// -----------------------------------------------------------------------------
// 2) actividad_usuario
// -----------------------------------------------------------------------------
construir("usuarios", [
  // T3: país sin espacios sobrantes y con solo la primera letra en mayúscula
  // (" Colombia", "COLOMBIA", "colombia" -> "Colombia").
  { $set: { _pais: { $trim: { input: "$pais" } } } },
  { $set: { pais: { $concat: [
      { $toUpper: { $substrCP: ["$_pais", 0, 1] } },
      { $toLower: { $substrCP: ["$_pais", 1, { $subtract: [{ $strLenCP: "$_pais" }, 1] }] } }
  ] } } },
  // T5: publicaciones, reacciones (limpias) y comentarios (con texto) del usuario.
  { $lookup: { from: "publicaciones", let: { id: "$_id" },
               pipeline: contar("usuario_id"), as: "_p" } },
  { $lookup: { from: "reacciones_limpias", let: { id: "$_id" },
               pipeline: contar("usuario_id"), as: "_r" } },
  { $lookup: { from: "comentarios", let: { id: "$_id" },
               pipeline: contar("usuario_id", comentarioConTexto), as: "_c" } },
  { $project: {
      _id: 1,
      nombre: 1,
      pais: 1,
      dispositivo: 1,
      publicaciones: primero("_p"),
      reacciones: primero("_r"),
      comentarios: primero("_c")
  } },
  // T6: interacciones y segmento de actividad.
  { $set: { interacciones: { $add: ["$publicaciones", "$reacciones", "$comentarios"] } } },
  { $set: { segmento: { $switch: { branches: [
      { case: { $gte: ["$interacciones", 40] }, then: "Alto" },
      { case: { $gte: ["$interacciones", 10] }, then: "Medio" },
      { case: { $gte: ["$interacciones", 1] },  then: "Bajo" }
    ], default: "Inactivo" } } } },
], "actividad_usuario");
print(`  países normalizados: ${JSON.stringify(dst.actividad_usuario.distinct("pais"))}`);

// -----------------------------------------------------------------------------
// 3) cumplimiento_campanas
// -----------------------------------------------------------------------------
const porcentaje = (logrado, meta) => ({
  $cond: [{ $gt: [meta, 0] },
          { $round: [{ $multiply: [{ $divide: [logrado, meta] }, 100] }, 1] },
          0]
});

construir("campanas", [
  // T4: fechas de la campaña como fecha (se conservan como contexto).
  { $set: { fecha_inicio: { $toDate: "$fecha_inicio" }, fecha_fin: { $toDate: "$fecha_fin" } } },
  // T5: reacciones y comentarios de las publicaciones asociadas a la campaña.
  { $lookup: { from: "reacciones_limpias", let: { pubs: "$publicaciones_asociadas" },
               pipeline: [ { $match: { $expr: { $in: ["$publicacion_id", "$$pubs"] } } }, { $count: "n" } ],
               as: "_r" } },
  { $lookup: { from: "comentarios", let: { pubs: "$publicaciones_asociadas" },
               pipeline: [ { $match: { $expr: { $and: [ { $in: ["$publicacion_id", "$$pubs"] }, comentarioConTexto ] } } },
                           { $count: "n" } ],
               as: "_c" } },
  { $project: {
      _id: 1,
      nombre: 1,
      fecha_inicio: 1,
      fecha_fin: 1,
      publicaciones: { $size: "$publicaciones_asociadas" },
      reacciones_logradas: primero("_r"),
      comentarios_logrados: primero("_c"),
      meta_reacciones: "$metricas_objetivo.reacciones",
      meta_comentarios: "$metricas_objetivo.comentarios"
  } },
  // T6: % de cumplimiento (1 decimal) y estado.
  { $set: {
      cumplimiento_reacciones: porcentaje("$reacciones_logradas", "$meta_reacciones"),
      cumplimiento_comentarios: porcentaje("$comentarios_logrados", "$meta_comentarios")
  } },
  { $set: { estado: { $switch: { branches: [
      { case: { $and: [ { $gte: ["$cumplimiento_reacciones", 100] }, { $gte: ["$cumplimiento_comentarios", 100] } ] },
        then: "Cumplida" },
      { case: { $or: [ { $gte: ["$cumplimiento_reacciones", 100] }, { $gte: ["$cumplimiento_comentarios", 100] } ] },
        then: "Parcial" }
    ], default: "No cumplida" } } } },
], "cumplimiento_campanas");

// -----------------------------------------------------------------------------
// Resumen de KPIs (mismas fórmulas que el dashboard)
// -----------------------------------------------------------------------------
const pct = (a, b) => Math.round((a / b) * 1000) / 10;
const k1 = dst.interacciones_publicacion.aggregate([{ $group: { _id: null, v: { $avg: "$interacciones" } } }]).next().v;
const nU = dst.actividad_usuario.countDocuments();
const k2 = pct(dst.actividad_usuario.countDocuments({ interacciones: { $gt: 0 } }), nU);
const k3 = pct(dst.cumplimiento_campanas.countDocuments({ estado: "Cumplida" }), dst.cumplimiento_campanas.countDocuments());
const k4 = pct(dst.actividad_usuario.countDocuments({ segmento: "Alto" }), nU);
print(`K1 interacciones por publicación = ${k1.toFixed(2)} (meta ≥ 10) ${k1 >= 10 ? "CUMPLE" : "NO CUMPLE"}`);
print(`K2 usuarios activos            = ${k2}% (meta ≥ 90%) ${k2 >= 90 ? "CUMPLE" : "NO CUMPLE"}`);
print(`K3 campañas cumplidas          = ${k3}% (meta ≥ 50%) ${k3 >= 50 ? "CUMPLE" : "NO CUMPLE"}`);
print(`K4 usuarios de alta actividad  = ${k4}% (meta ≥ 10%) ${k4 >= 10 ? "CUMPLE" : "NO CUMPLE"}`);
print(`actualizar.js · fin (${((new Date() - inicio) / 1000).toFixed(1)} s)`);
