package app

import (
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// sampleMessage construye un mensaje pendiente con un destino, listo para msg_put.
func sampleMessage(owner string) model.Message {
	now := time.Now().UTC()
	key, text := unique("clave"), unique("copia")
	return model.Message{
		ID: model.MessageID("tk_x", key), TokenID: "tk_x", IdempotencyKey: key,
		BodyHash: model.BodyHash("T", text, ""), Title: "T", Message: text,
		CreatedAt: model.FormatTime(now), ExpiresAt: model.FormatTime(now.Add(24 * time.Hour)), Owner: owner,
		Deliveries: []model.Delivery{{
			DestinationID: "ds_x", Status: model.DeliveryPending, NextAt: model.FormatTime(now.Add(time.Hour)),
			TriedBy: []string{}, UpdatedAt: model.FormatTime(now),
		}},
	}
}
