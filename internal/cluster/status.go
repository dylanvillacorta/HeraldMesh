package cluster

import (
	"crypto/ecdh"
	"fmt"
	"math"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func derivePubFromPriv(privBytes []byte) (*ecdh.PrivateKey, []byte, error) {
	sk, err := ecdh.X25519().NewPrivateKey(privBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("clave privada X25519 inválida: %w", err)
	}
	return sk, sk.PublicKey().Bytes(), nil
}

// IsRemoved indica si el nodo propio fue retirado del clúster (N15).
func (c *Cluster) IsRemoved() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.removed
}

// IsDisabled indica si el nodo propio tiene enabled = false (N16).
func (c *Cluster) IsDisabled() bool {
	nv, ok := c.state.Snapshot().NodeByID(c.nodeID)
	if !ok {
		return true
	}
	return !nv.Data.Enabled
}

// IsOperational indica si el nodo puede aceptar mensajes nuevos en /notify (M1, N15, N16).
func (c *Cluster) IsOperational() bool {
	return !c.IsRemoved() && !c.IsDisabled()
}

// SetHistoryDays actualiza en memoria el valor mostrado en GET /api/cluster.
func (c *Cluster) SetHistoryDays(days int) {
	c.mu.Lock()
	c.historyDays = days
	c.mu.Unlock()
}

// Status construye la respuesta completa de GET /api/cluster (contratos.md 2.6).
func (c *Cluster) Status() ClusterStatus {
	snap := c.state.Snapshot()
	now := c.now().UTC()

	c.mu.RLock()
	removed := c.removed
	historyDays := c.historyDays
	keyPersistErr := c.keyPersistErr
	reencryptErr := c.reencryptErr
	pendingRot := make(map[string]bool)
	var rotStatus *RotationStatus
	if c.rotation != nil && (c.rotation.rerotating || len(c.rotation.pending) > 0 || len(c.rotation.failed) > 0) {
		rs := c.rotationSnapshotLocked(c.rotation)
		rotStatus = &rs
		for pid := range c.rotation.pending {
			pendingRot[pid] = true
		}
	}
	liveInvites := make(map[string]bool, len(c.inviteSecrets))
	for _, entry := range c.inviteSecrets {
		if entry.secretHash != "" && now.Before(entry.expiresAt) {
			liveInvites[entry.secretHash] = true
		}
	}
	peerCopy := make(map[string]peerState, len(c.peers))
	for k, v := range c.peers {
		peerCopy[k] = *v
	}
	c.mu.RUnlock()

	nodeState := "ok"
	selfEnabled := true
	selfHasURL := false
	if nv, ok := snap.NodeByID(c.nodeID); ok {
		selfEnabled = nv.Data.Enabled
		selfHasURL = nv.Data.URL != nil && *nv.Data.URL != ""
	}
	if removed {
		nodeState = "removed"
	} else if !selfEnabled {
		nodeState = "disabled"
	}

	rawNodes := snap.Nodes()
	nodes := make([]NodeStatus, 0, len(rawNodes))
	warnings := []Warning{}

	if removed {
		selfID := c.nodeID
		warnings = append(warnings, Warning{
			Code:     "removed",
			Severity: "critical",
			NodeID:   &selfID,
			Message:  "Este nodo fue retirado del clúster. Debe volver a unirse con una invitación nueva.",
		})
	} else if !selfHasURL {
		selfID := c.nodeID
		warnings = append(warnings, Warning{
			Code:     "no_public_url",
			Severity: "warning",
			NodeID:   &selfID,
			Message:  "Configura una dirección pública en este nodo antes de invitar a otros.",
		})
	}

	for _, nv := range rawNodes {
		id := nv.Record.ID
		isSelf := id == c.nodeID
		ns := NodeStatus{
			ID:           id,
			URL:          nv.Data.URL,
			Enabled:      nv.Data.Enabled,
			Self:         isSelf,
			Status:       "unknown",
			ConfigInSync: isSelf,
		}
		if isSelf {
			ns.Status = "ok"
		} else if ps, ok := peerCopy[id]; ok {
			ns.Status = ps.status
			ns.ClockSkewMs = ps.clockSkewMs
			ns.ConfigInSync = ps.configInSync
			if ps.hasLastOK {
				t := model.FormatTime(ps.lastOKAt)
				ns.LastOKAt = &t
			}
			if ps.lastError != "" {
				e := ps.lastError
				ns.LastError = &e
			}
			// C9: avisos por desvío de reloj.
			absSkew := int64(math.Abs(float64(ps.clockSkewMs)))
			nodeIDCopy := id
			if absSkew > CriticalClockSkew.Milliseconds() {
				warnings = append(warnings, Warning{
					Code:     "clock_skew",
					Severity: "critical",
					NodeID:   &nodeIDCopy,
					Message:  fmt.Sprintf("El reloj de %s está desviado más de 60 segundos (%d ms).", id, ps.clockSkewMs),
				})
			} else if absSkew > WarnClockSkew.Milliseconds() {
				warnings = append(warnings, Warning{
					Code:     "clock_skew",
					Severity: "warning",
					NodeID:   &nodeIDCopy,
					Message:  fmt.Sprintf("El reloj de %s está desviado más de 30 segundos (%d ms).", id, ps.clockSkewMs),
				})
			}
			// N17: aviso cuando /health responde pero /sync da 404 (excepto mientras tiene rotación pendiente).
			if ps.status == "unauthorized" && !pendingRot[id] {
				warnings = append(warnings, Warning{
					Code:     "node_unauthorized",
					Severity: "critical",
					NodeID:   &nodeIDCopy,
					Message:  fmt.Sprintf("%s responde a /health pero rechaza /sync; quizá deba volver a unirse o revisar su reloj.", id),
				})
			} else if ps.status == "unreachable" {
				warnings = append(warnings, Warning{
					Code:     "node_unreachable",
					Severity: "warning",
					NodeID:   &nodeIDCopy,
					Message:  fmt.Sprintf("No se puede conectar con %s.", id),
				})
			}
			// N11: nodo que no recibió la rotación en el plazo de 2 minutos.
			if ps.rejoinRequired {
				warnings = append(warnings, Warning{
					Code:     "rejoin_required",
					Severity: "critical",
					NodeID:   &nodeIDCopy,
					Message:  fmt.Sprintf("%s no recibió la clave nueva y debe volver a unirse.", id),
				})
			}
		}
		nodes = append(nodes, ns)
	}

	invites := []InviteSummary{}
	conflicts := []model.Conflict{}
	diskView := DiskStatusView{OK: true, ReadOnly: false, Error: nil}
	if c.store != nil {
		if list, err := c.store.ListInvites(); err == nil {
			nowStr := model.FormatTime(now)
			for _, inv := range list {
				// N3: mostrar solo invitaciones cuyo secreto sigue vivo en memoria.
				if inv.ExpiresAt > nowStr && liveInvites[inv.SecretHash] {
					invites = append(invites, InviteSummary{
						NodeID:    inv.NodeID,
						URL:       inv.URL,
						ExpiresAt: inv.ExpiresAt,
					})
				}
			}
		}
		if list, err := c.store.ListConflicts(); err == nil {
			conflicts = list
		}
		ds := c.store.DiskStatus()
		diskView.OK = ds.OK
		diskView.ReadOnly = ds.ReadOnly
		if ds.Error != "" {
			e := ds.Error
			diskView.Error = &e
		}
		if ds.ReadOnly {
			warnings = append(warnings, Warning{
				Code:     "read_only",
				Severity: "critical",
				NodeID:   nil,
				Message:  "La base de datos está en modo solo lectura; no se permiten cambios de configuración.",
			})
		} else if !ds.OK || keyPersistErr != "" || reencryptErr != "" {
			if diskView.OK {
				diskView.OK = false
				if keyPersistErr != "" {
					e := keyPersistErr
					diskView.Error = &e
				} else if reencryptErr != "" {
					e := reencryptErr
					diskView.Error = &e
				}
			}
			msg := "Error al escribir en disco; los mensajes siguen enviándose desde memoria."
			if keyPersistErr != "" {
				msg = "Error al guardar cluster.key; se reintentará automáticamente."
			} else if reencryptErr != "" {
				msg = "Error al recifrar datos tras rotación de clave; se reintentará automáticamente."
			}
			warnings = append(warnings, Warning{
				Code:     "disk_error",
				Severity: "critical",
				NodeID:   nil,
				Message:  msg,
			})
		}
	}

	queue := QueueStatus{Owned: 0, Copies: 0, Capacity: 10000}
	if c.queueStatusFn != nil {
		queue = c.queueStatusFn()
	}

	return ClusterStatus{
		Self:      c.nodeID,
		Epoch:     c.kr.Epoch(),
		KeyID:     c.kr.CurrentKeyID(),
		State:     nodeState,
		Nodes:     nodes,
		Invites:   invites,
		Conflicts: conflicts,
		Warnings:  warnings,
		Rotation:  rotStatus,
		Queue:     queue,
		Disk:      diskView,
		Settings:  SettingsStatus{HistoryDays: historyDays},
	}
}
