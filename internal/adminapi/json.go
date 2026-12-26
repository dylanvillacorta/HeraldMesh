package adminapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"unicode/utf8"
)

// maxBodyBytes acota el cuerpo de cualquier petición: el mayor, un destino de
// correo con 20 destinatarios, no llega a 10 KB.
const maxBodyBytes = 64 << 10

func writeJSON(w http.ResponseWriter, status int, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("serializar respuesta: %w", err)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	// Si el cliente ya cerró la conexión no queda nada que responder.
	_, _ = w.Write(raw)
	return nil
}

// readJSON lee un único objeto JSON en UTF-8. Los campos desconocidos se ignoran.
func readJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return invalidJSON("El cuerpo de la petición es demasiado grande.")
		}
		return invalidJSON("No se pudo leer el cuerpo de la petición.")
	}
	return decodeObject(raw, dst)
}

func decodeObject(raw []byte, dst any) error {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return invalidJSON("El cuerpo no es un JSON válido.")
	}
	if trimmed := bytes.TrimLeft(raw, " \t\r\n"); trimmed[0] != '{' {
		return invalidJSON("El cuerpo debe ser un objeto JSON.")
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return invalidJSON("Algún campo del cuerpo tiene un tipo incorrecto.")
	}
	return nil
}

// optional distingue un campo presente de uno ausente. null cuenta como ausente:
// así se escribe un valor ausente en contratos.md.
type optional[T any] struct {
	set   bool
	value T
}

func (o *optional[T]) UnmarshalJSON(raw []byte) error {
	*o = optional[T]{}
	if string(raw) == "null" {
		return nil
	}
	if err := json.Unmarshal(raw, &o.value); err != nil {
		return err
	}
	o.set = true
	return nil
}

// nullable es un campo donde null es un valor: la dirección de un nodo que deja
// de tenerla.
type nullable[T any] struct {
	set   bool
	value *T
}

func (n *nullable[T]) UnmarshalJSON(raw []byte) error {
	*n = nullable[T]{set: true}
	return json.Unmarshal(raw, &n.value)
}

func pointerOrNil(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
