// agregar_reacciones.js — evidencia de automatización (EP3, apartado 2).
// Agrega 20 reacciones NUEVAS de prueba a contentflow.reacciones, simulando la carga
// de un nuevo día de actividad. Son datos simulados para la evidencia, no reales.
//
// Diseño (para que el cambio se vea en los KPIs):
//   · 9 usuarios que hoy están «Inactivo» reaccionan 2 veces cada uno (18 reacciones únicas):
//     una a una publicación de la campaña «Innovación Abierta» (camp_12) y otra a una de
//     «Tips de Estudio» (camp_9).
//   · 2 de las 20 son duplicados exactos (mismo usuario, publicación, tipo y fecha), como
//     el problema de calidad original: NiFi (T1) debe eliminarlas → reacciones_limpias +18.
//
// Es re-ejecutable: usa replaceOne con upsert por _id, así que correrlo dos veces no agrega más.
db = db.getSiblingDB("contentflow");

const usuarios = ["user_1", "user_3", "user_9", "user_11", "user_13", "user_26", "user_44", "user_52", "user_58"];
const pubsCamp12 = ["pub_165", "pub_139", "pub_259", "pub_205", "pub_29", "pub_534", "pub_23", "pub_172", "pub_497"];
const pubsCamp9 = ["pub_319", "pub_508", "pub_166", "pub_183", "pub_424", "pub_276", "pub_379", "pub_467", "pub_275"];
const tipos = ["Me gusta", "Me encanta", "Me divierte"];

const nuevas = [];
usuarios.forEach((u, i) => {
  const dia = String(10 + i).padStart(2, "0");
  nuevas.push({ usuario_id: u, publicacion_id: pubsCamp12[i], tipo_reaccion: tipos[i % 3], fecha: `2025-06-${dia}T20:15:00` });
  nuevas.push({ usuario_id: u, publicacion_id: pubsCamp9[i], tipo_reaccion: tipos[(i + 1) % 3], fecha: `2025-06-${dia}T21:40:00` });
});
// 2 duplicados exactos (doble envío de la misma reacción)
nuevas.push({ ...nuevas[0] });
nuevas.push({ ...nuevas[1] });

const antes = db.reacciones.countDocuments();
nuevas.forEach((r, i) => {
  const _id = `react_${4841 + i}`;
  db.reacciones.replaceOne({ _id }, { _id, ...r }, { upsert: true });
});
print(`reacciones: ${antes} -> ${db.reacciones.countDocuments()} (+${db.reacciones.countDocuments() - antes})`);
print(`reacciones de prueba presentes (react_4841..react_4860): ${db.reacciones.countDocuments({ _id: { $in: nuevas.map((_, i) => `react_${4841 + i}`) } })}`);
