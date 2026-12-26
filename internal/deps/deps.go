// Package deps mantiene las dependencias directas aprobadas en go.mod hasta que
// los paquetes reales las importen; borrar este archivo cuando eso ocurra.
package deps

import (
	_ "github.com/nicholas-fedor/shoutrrr"
	_ "golang.org/x/crypto/argon2"
	_ "modernc.org/sqlite"
)
