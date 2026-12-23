package main

import (
	"context"
	"log"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

const receiptDriftThreshold = 3

// Session-local diagnostics, guarded by deliveryMu. These never select
// transports, change deadlines, or authorize retirement. Preserve them through
// self-exec.
type receiptDiagnostics struct {
	HostVersion string `json:"host_version,omitempty"`
	FirstRecord string `json:"first_record,omitempty"`
	Consecutive int    `json:"consecutive,omitempty"`
	Drift       bool   `json:"drift,omitempty"`
}

type receiptObservation struct {
	size   int64
	grew   bool
	record string
}

func (o *receiptObservation) growth(path string) {
	if size, ok := transcriptFileSize(path); ok {
		o.grew = o.grew || size > o.size
		o.size = size
	}
}

// Classify only AFTER the unchanged strict receipt predicate succeeds. No
// unknown envelope or marker-shaped prose becomes receipt evidence here.
func (o *receiptObservation) scan(path string, offset int64, marker string, discarding *bool) int64 {
	o.growth(path)
	if path == "" || marker == "" {
		return offset
	}
	next, _ := scanReceiptRecords(path, offset, discarding, func(line []byte) bool {
		recType, ok := matchTranscriptReceipt(line, marker)
		if !ok {
			return false
		}
		o.record = recType
		return true
	})
	return next
}

func (a *adapter) setReceiptHostVersion(version string) {
	normalized := ipc.ReceiptHostVersion(version)
	a.deliveryMu.Lock()
	a.receiptDiagnostics.HostVersion = normalized
	a.deliveryMu.Unlock()
}

// wireClientVersion returns the host version captured on the upgrade wire
// transport (when available). Never call while holding deliveryMu.
func (a *adapter) wireClientVersion() string {
	wire := a.upgrade.wire
	if wire == nil {
		return ""
	}
	wire.mu.Lock()
	defer wire.mu.Unlock()
	if wire.state.InitializeParams != nil && wire.state.InitializeParams.ClientInfo != nil && wire.state.InitializeParams.ClientInfo.Version != "" {
		return ipc.ReceiptHostVersion(wire.state.InitializeParams.ClientInfo.Version)
	}
	return ""
}

func (a *adapter) resetReceiptDiagnostics() {
	a.deliveryMu.Lock()
	a.receiptDiagnostics = receiptDiagnostics{HostVersion: a.receiptDiagnostics.HostVersion}
	a.receiptDriftSent = nil
	a.deliveryMu.Unlock()
}

// deliveryMu held. Fetch confirmations log the first record too, but fetch
// expiry does not participate in the consecutive LIVE attempt alarm.
// Fetch confirmation deliberately preserves the live streak because its
// tool-result trailer does not prove live receipt shapes are still recognized.
func (a *adapter) receiptConfirmed(record string) {
	d := &a.receiptDiagnostics
	if d.FirstRecord == "" && record != "" {
		d.FirstRecord = record
		log.Printf("first delivery confirmed by record=%s (host %s)", record, ipc.ReceiptHostVersion(d.HostVersion))
	}
}

// deliveryMu held; each live attempt calls this once at its terminal
// observation.
func (a *adapter) receiptUnconfirmed(o receiptObservation, expired bool) {
	d := &a.receiptDiagnostics
	if !expired || !o.grew || o.record != "" {
		d.Consecutive = 0
		return
	}
	d.Consecutive++
	if d.Consecutive >= receiptDriftThreshold && !d.Drift {
		d.Drift = true
		log.Print(ipc.ReceiptShapeHint(ipc.ReceiptHostVersion(d.HostVersion)))
	}
}

// recordLiveReceiptOutcome records the terminal receipt observation of a live
// push attempt. Only viaPreInvocation expired-with-growth misses increment
// Consecutive: direct agentapi SYSTEM_MESSAGE deliveries can defer while tool
// steps grow the transcript, so an unconfirmed agentapi attempt must never
// count toward receipt shape drift.
func (a *adapter) recordLiveReceiptOutcome(via string, o receiptObservation, expired bool) {
	wireVer := a.wireClientVersion()
	a.deliveryMu.Lock()
	defer a.deliveryMu.Unlock()
	if a.receiptDiagnostics.HostVersion == "" && wireVer != "" {
		a.receiptDiagnostics.HostVersion = wireVer
	}
	if o.record != "" {
		a.receiptDiagnostics.Consecutive = 0
		a.receiptConfirmed(o.record)
		return
	}
	if via == viaPreInvocation {
		a.receiptUnconfirmed(o, expired)
		return
	}
	if via == "" && !expired {
		// Transport failure before receipt observation breaks any live streak.
		a.receiptUnconfirmed(o, false)
	}
}

func (a *adapter) receiptDriftHost() string {
	wireVer := a.wireClientVersion()
	a.deliveryMu.Lock()
	defer a.deliveryMu.Unlock()
	if a.receiptDiagnostics.HostVersion == "" && wireVer != "" {
		a.receiptDiagnostics.HostVersion = wireVer
	}
	if a.receiptDiagnostics.Drift {
		return ipc.ReceiptHostVersion(a.receiptDiagnostics.HostVersion)
	}
	return ""
}

// Send diagnostic-only reports separately from eligibility: an older strict
// delivery_report parser can ignore them without losing a capability change.
// Legacy peers receive an empty-state diagnostic update; old brokers ignore
// it, so reporting can never reset their probe admission latch.
func (a *adapter) publishReceiptDrift() {
	a.deliveryPublishMu.Lock()
	defer a.deliveryPublishMu.Unlock()
	wireVer := a.wireClientVersion()
	a.deliveryMu.Lock()
	if a.receiptDiagnostics.HostVersion == "" && wireVer != "" {
		a.receiptDiagnostics.HostVersion = wireVer
	}
	conn := a.CurrentConn()
	if !a.receiptDiagnostics.Drift || conn == nil || conn == a.receiptDriftSent {
		a.deliveryMu.Unlock()
		return
	}
	host := ipc.ReceiptHostVersion(a.receiptDiagnostics.HostVersion)
	op := ipc.OpRenderState
	if a.deliveryAccepted.Load() {
		op = ipc.OpDeliveryReport
	}
	frame := struct {
		Op   ipc.Op `json:"op"`
		Host string `json:"receipt_shape_drift"`
	}{op, host}
	a.deliveryMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	err := conn.WriteJSONContext(ctx, frame)
	cancel()
	if err == nil {
		a.deliveryMu.Lock()
		if a.receiptDiagnostics.Drift {
			a.receiptDriftSent = conn
		}
		a.deliveryMu.Unlock()
	}
}
