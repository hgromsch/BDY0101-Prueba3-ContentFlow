// Vacía contentflow.reacciones_limpias antes de repetir la limpieza en NiFi
// (paso previo de la evidencia de automatización). Usa deleteMany para conservar
// la colección y sus índices; NiFi la vuelve a llenar con PutMongoRecord.
db = db.getSiblingDB("contentflow");
const antes = db.reacciones_limpias.countDocuments();
const r = db.reacciones_limpias.deleteMany({});
print(`reacciones_limpias: ${antes} -> ${db.reacciones_limpias.countDocuments()} (eliminados ${r.deletedCount})`);
