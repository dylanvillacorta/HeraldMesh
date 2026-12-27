// Package store implementa la persistencia en SQLite (modernc.org/sqlite, sin
// CGO) en modo WAL, las migraciones numeradas (S4), el almacenamiento cifrado
// de secretos y mensajes (C7), el escritor en segundo plano por lotes que nunca
// bloquea a quien llama (S1, S2), el modo degradado de solo lectura (S3), la
// detección de nodo sin configurar (S6) y datos incoherentes (S7), la purga
// del historial (S5), el archivado de claves vencidas (M5) y el recifrado
// transaccional resumible (N14).
//
// Uso típico:
//   - Comprobar si /data está vacío con DetectUnconfigured.
//   - Abrir la base con Open(Options{...}) y verificar coherencia con CheckConsistency.
//   - Guardar y cargar registros replicados con SaveRecords y LoadRecords.
//   - Encolar escrituras de mensajes sin bloquear con EnqueueMessage y consultar
//     el estado del disco con DiskStatus.
//   - Cerrar ordenadamente con Close.
package store
