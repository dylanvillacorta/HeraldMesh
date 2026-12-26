// Package state mantiene la copia inmutable en memoria de la configuración
// replicada (R11), ejecuta ediciones locales con linaje y borrado en cascada
// (R3, R7, R9), fusiona cambios remotos con borrado definitivo y detección de
// conflictos (R4, R5, R6, R8, R10), calcula respuestas a config_digest y expone
// consultas rápidas sin bloqueos para /notify, /sync y la API privada.
//
// Uso típico:
//   - Crear la instancia con New(selfNodeID, store, initialRecords, now).
//   - Consultar datos desde cualquier goroutine con Snapshot() (inmutable).
//   - Aplicar cambios locales con PutLocal, PutBatchLocal o Delete*Cascade.
//   - Fusionar cambios remotos con ApplyRemote y responder digests con RespondDigest.
//   - Suscribirse a cambios aplicados con Subscribe para que internal/cluster
//     los reparta mediante config_push.
package state
