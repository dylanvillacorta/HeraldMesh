// Package keyring gestiona la clave actual y anterior del clúster, sus
// derivaciones HKDF-SHA256, el identificador público key_id, el archivo
// /data/cluster.key con escritura atómica, el cifrado de almacenamiento (C7) y
// el par de claves X25519 junto con el envoltorio de key_rotate (N10, N12).
//
// Los sobres de /sync pertenecen a internal/cluster, pero este paquete expone
// SyncKeyForNode y CurrentSyncKey/PreviousSyncKey para obtener la clave derivada
// por emisor según docs/contratos.md (sección 3.1).
//
// Uso típico:
//   - Crear un llavero nuevo con GenerateClusterKey + New y guardarlo con SaveFile.
//   - Cargarlo al arrancar con LoadFile.
//   - Cifrar/descifrar secretos y payloads de SQLite con Encrypt/Decrypt.
//   - Adoptar una rotación con CanAdoptRotation y Rotate.
//   - Envolver/desenvolver una clave nueva con WrapClusterKey/UnwrapClusterKey.
package keyring
