package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// PushRecords envía config_push en paralelo a todos los nodos activos
// (incluidos los deshabilitados por N16). Un nodo caído no bloquea a los demás.
func (c *Cluster) PushRecords(ctx context.Context, records []model.Record) {
	if len(records) == 0 {
		return
	}
	peers := c.activePeers()
	if len(peers) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, p := range peers {
		peerID := p.Record.ID
		peerURL := *p.Data.URL
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.pushRecordsToPeer(ctx, peerID, peerURL, records)
		}()
	}
	wg.Wait()
}

func (c *Cluster) pushRecordsToPeer(ctx context.Context, peerID, peerURL string, records []model.Record) error {
	resp, err := c.sendToNode(ctx, peerID, peerURL, c.requestTimeout, false, OpConfigPush, ConfigPushRequest{Records: records})
	if err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("config_push rechazado por %s: %s", peerID, resp.Error)
	}
	var out ConfigPushResponse
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return fmt.Errorf("decodificar respuesta config_push: %w", err)
	}
	if len(out.Records) > 0 {
		c.applyRemoteRecords(out.Records)
	}
	return nil
}

// SyncDigestAll ejecuta config_digest en paralelo contra todos los nodos activos.
func (c *Cluster) SyncDigestAll(ctx context.Context) {
	peers := c.activePeers()
	if len(peers) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, p := range peers {
		peerID := p.Record.ID
		peerURL := *p.Data.URL
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.syncDigestPeer(ctx, peerID, peerURL)
		}()
	}
	wg.Wait()
}

// SyncDigestPeer ejecuta config_digest contra un par concreto y responde a want con config_push.
func (c *Cluster) SyncDigestPeer(ctx context.Context, peerID string) error {
	url, err := c.peerURL(peerID)
	if err != nil {
		return err
	}
	return c.syncDigestPeer(ctx, peerID, url)
}

func (c *Cluster) syncDigestPeer(ctx context.Context, peerID, peerURL string) error {
	entries := c.state.Snapshot().DigestEntries()
	if entries == nil {
		entries = []model.DigestEntry{}
	}
	resp, err := c.sendToNode(ctx, peerID, peerURL, c.requestTimeout, false, OpConfigDigest, ConfigDigestRequest{Entries: entries})
	if err != nil {
		c.mu.Lock()
		c.peerLocked(peerID).configInSync = false
		c.mu.Unlock()
		return err
	}
	if !resp.OK {
		c.mu.Lock()
		c.peerLocked(peerID).configInSync = false
		c.mu.Unlock()
		return fmt.Errorf("config_digest rechazado por %s: %s", peerID, resp.Error)
	}
	var out ConfigDigestResponse
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return fmt.Errorf("decodificar respuesta config_digest: %w", err)
	}
	if len(out.Records) > 0 {
		c.applyRemoteRecords(out.Records)
	}

	inSync := true
	if len(out.Want) > 0 {
		snap := c.state.Snapshot()
		toPush := make([]model.Record, 0, len(out.Want))
		for _, w := range out.Want {
			if rec, ok := snap.Record(w.Kind, w.ID); ok {
				toPush = append(toPush, rec)
			}
		}
		if len(toPush) > 0 {
			if err := c.pushRecordsToPeer(ctx, peerID, peerURL, toPush); err != nil {
				inSync = false
			}
		}
	}

	c.mu.Lock()
	c.peerLocked(peerID).configInSync = inSync
	c.mu.Unlock()
	return nil
}
