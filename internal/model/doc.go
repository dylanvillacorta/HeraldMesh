// Package model define los tipos compartidos del dominio de HeraldMesh
// (registros replicados de configuración, datos de cada entidad, mensajes,
// entregas, conflictos e IDs), junto con las funciones de generación y
// validación según las reglas R1, R2, R6, R12, N2 y M2–M5.
//
// No depende de otros paquetes internos ni de red o disco. Las estructuras
// usan las etiquetas JSON exactas definidas en docs/contratos.md (sección 3.3).
//
// Uso típico:
//   - Crear y validar identificadores con GenerateID, ValidateID y ValidateNodeID.
//   - Validar URLs de nodos con ValidateNodeURL.
//   - Validar datos de un registro con ValidateRecordData (devuelve *ValidationError
//     con el campo que falla para que la API responda field).
//   - Calcular ID y huella de un mensaje con MessageID y BodyHash.
package model
