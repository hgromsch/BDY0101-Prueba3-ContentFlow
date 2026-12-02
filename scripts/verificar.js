// verificar.js — comprueba las 4 colecciones generadas (reacciones_limpias + 3 analíticas):
// cantidad de documentos, campos obligatorios, tipos y reglas de la pauta.
const src = db.getSiblingDB("contentflow");
const dst = db.getSiblingDB("contentflow_analitica");
const ok = (c) => (c ? "OK " : "ERROR ");

print("== contentflow.reacciones_limpias (T1, NiFi)");
const dupsOrig = src.reacciones.aggregate([
  { $group: { _id: { u: "$usuario_id", p: "$publicacion_id", t: "$tipo_reaccion", f: "$fecha" }, n: { $sum: 1 } } },
  { $match: { n: { $gt: 1 } } }, { $group: { _id: null, sobrantes: { $sum: { $subtract: ["$n", 1] } } } }
]).toArray();
const dupsLimp = src.reacciones_limpias.aggregate([
  { $group: { _id: { u: "$usuario_id", p: "$publicacion_id", t: "$tipo_reaccion", f: "$fecha" }, n: { $sum: 1 } } },
  { $match: { n: { $gt: 1 } } }, { $count: "n" }
]).toArray();
print(`  reacciones=${src.reacciones.countDocuments()} · duplicados sobrantes=${dupsOrig.length ? dupsOrig[0].sobrantes : 0}`);
print(`  ${ok(dupsLimp.length === 0)}reacciones_limpias=${src.reacciones_limpias.countDocuments()} · grupos duplicados=${dupsLimp.length ? dupsLimp[0].n : 0}`);

print("== contentflow_analitica.interacciones_publicacion");
const ip = dst.interacciones_publicacion;
print(`  ${ok(ip.countDocuments() === src.publicaciones.countDocuments())}documentos=${ip.countDocuments()}`);
print(`  ${ok(ip.countDocuments({ fecha_publicacion: { $type: "date" } }) === ip.countDocuments())}fecha_publicacion tipo date: ${ip.countDocuments({ fecha_publicacion: { $type: "date" } })}`);
print(`  ${ok(ip.countDocuments({ hora: { $gte: 0, $lte: 23 } }) === ip.countDocuments())}hora en 0–23: ${ip.countDocuments({ hora: { $gte: 0, $lte: 23 } })}`);
print(`  ${ok(ip.countDocuments({ $expr: { $ne: ["$interacciones", { $add: ["$reacciones", "$comentarios"] }] } }) === 0)}interacciones = reacciones + comentarios`);
const sumR = ip.aggregate([{ $group: { _id: null, r: { $sum: "$reacciones" }, c: { $sum: "$comentarios" } } }]).next();
print(`  suma reacciones=${sumR.r} (= reacciones_limpias) · suma comentarios=${sumR.c} (con texto)`);
printjson(ip.findOne({}, { _id: 1, categoria: 1, tipo: 1, fecha_publicacion: 1, hora: 1, reacciones: 1, comentarios: 1, interacciones: 1 }));

print("== contentflow_analitica.actividad_usuario");
const au = dst.actividad_usuario;
print(`  ${ok(au.countDocuments() === src.usuarios.countDocuments())}documentos=${au.countDocuments()}`);
const paises = au.distinct("pais");
print(`  ${ok(paises.length === 6)}países (${paises.length}): ${paises.join(", ")}`);
print(`  segmentos: ${JSON.stringify(au.aggregate([{ $group: { _id: "$segmento", n: { $sum: 1 } } }, { $sort: { n: -1 } }]).toArray())}`);
printjson(au.find({}, { _id: 1, nombre: 1, pais: 1, dispositivo: 1, publicaciones: 1, reacciones: 1, comentarios: 1, interacciones: 1, segmento: 1 }).sort({ interacciones: -1 }).limit(1).toArray()[0]);

print("== contentflow_analitica.cumplimiento_campanas");
const cc = dst.cumplimiento_campanas;
print(`  ${ok(cc.countDocuments() === src.campanas.countDocuments())}documentos=${cc.countDocuments()}`);
cc.find({}, { nombre: 1, reacciones_logradas: 1, meta_reacciones: 1, cumplimiento_reacciones: 1,
              comentarios_logrados: 1, meta_comentarios: 1, cumplimiento_comentarios: 1, estado: 1 })
  .sort({ _id: 1 }).toArray()
  .sort((a, b) => parseInt(a._id.split("_")[1]) - parseInt(b._id.split("_")[1]))
  .forEach((d) => print(`  ${d._id.padEnd(8)} ${d.nombre.padEnd(20)} R ${String(d.reacciones_logradas).padStart(3)}/${String(d.meta_reacciones).padStart(3)} = ${String(d.cumplimiento_reacciones).padStart(5)}%  ` +
                        `C ${String(d.comentarios_logrados).padStart(2)}/${String(d.meta_comentarios).padStart(2)} = ${String(d.cumplimiento_comentarios).padStart(5)}%  ${d.estado}`));
print(`== colecciones en contentflow_analitica: ${dst.getCollectionNames().sort().join(", ")}`);
