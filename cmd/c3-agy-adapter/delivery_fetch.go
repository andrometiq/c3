package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxAgyFetchObservers = 64

type agyFetchObserver struct {
	conn       *ipc.Conn
	path       string
	token      string
	members    []ipc.FetchReceiptMember
	offset     int64
	deadline   time.Time
	discarding bool
	confirmed  bool
	reporting  bool
}

// fullTranscriptPathFor returns the untruncated transcript_full.jsonl sibling
// of path when present (Antigravity truncates large tool outputs in
// transcript.jsonl while writing full content to transcript_full.jsonl),
// falling back to path itself.
func fullTranscriptPathFor(path string) string {
	if path == "" {
		return ""
	}
	if filepath.Base(path) == "transcript.jsonl" {
		full := filepath.Join(filepath.Dir(path), "transcript_full.jsonl")
		if fi, err := os.Stat(full); err == nil && fi.Mode().IsRegular() {
			return full
		}
	}
	return path
}

func (a *adapter) fetchTranscriptPath() string {
	a.pushMu.Lock()
	ep := a.push
	tp := a.transcriptPath
	cid := a.convID
	a.pushMu.Unlock()
	if tp == "" {
		if cid == "" {
			cid = ep.conversationID
		}
		if cid == "" {
			cid = ownerPresenceConversationID()
		}
		if cid == "" {
			if hID, htp := readOwnerHandoffConversationID(startupParentPID); hID != "" {
				cid = hID
				tp = htp
			}
		}
		if tp == "" && cid != "" {
			tp = transcriptPathFor(ep.appDataDir, cid)
		}
	}
	return fullTranscriptPathFor(tp)
}

func (a *adapter) deliveryFetchEligible() bool {
	if !a.mcpInitialized() {
		return false
	}
	_, ok := transcriptFileSize(a.fetchTranscriptPath())
	return ok
}

func (a *adapter) fetchReceiptAccepted() bool {
	a.deliveryMu.Lock()
	defer a.deliveryMu.Unlock()
	return a.deliveryAccepted.Load() && a.deliveryFetchAccepted
}

func (a *adapter) pendingFetchObserverCount() int {
	a.deliveryMu.Lock()
	n := len(a.deliveryFetchObservers) + a.deliveryFetchPreparing
	a.deliveryMu.Unlock()
	return n
}

func (a *adapter) toolAttemptFetch(ctx context.Context, fq ipc.FetchQueueReq) (*mcp.CallToolResult, error) {
	conn := a.currentConn()
	if conn == nil {
		return toolErrorResult("broker reconnecting — retry fetch_queue in a moment"), nil
	}
	var observer *agyFetchObserver
	if fq.Ack {
		path := a.fetchTranscriptPath()
		offset, readable := transcriptFileSize(path)
		if !readable {
			return toolErrorResult("fetch receipt observation unavailable; retry or use ack:false to peek"), nil
		}
		a.deliveryMu.Lock()
		if len(a.deliveryFetchObservers)+a.deliveryFetchPreparing >= maxAgyFetchObservers {
			a.deliveryMu.Unlock()
			return toolErrorResult("fetch receipt observation limit reached; retry later"), nil
		}
		a.deliveryFetchPreparing++
		a.deliveryMu.Unlock()
		defer func() {
			a.deliveryMu.Lock()
			a.deliveryFetchPreparing--
			a.deliveryMu.Unlock()
		}()
		observer = &agyFetchObserver{
			conn:     conn,
			path:     path,
			offset:   offset,
			deadline: time.Now().Add(60 * time.Second),
		}
		fq.Lease = json.RawMessage("true")
	}

	ch := make(chan ipc.FetchQueueResp, 1)
	a.FetchMu.Lock()
	a.Fetches[fq.ID] = ch
	a.FetchMu.Unlock()
	defer func() { a.FetchMu.Lock(); delete(a.Fetches, fq.ID); a.FetchMu.Unlock() }()

	if err := conn.WriteJSONContext(ctx, fq); err != nil {
		return toolErrorResult("fetch broker write failed"), nil
	}
	select {
	case <-ctx.Done():
		return toolErrorResult("canceled"), nil
	case <-time.After(60 * time.Second):
		return toolErrorResult("fetch_queue timeout"), nil
	case resp := <-ch:
		if resp.Err != "" {
			return toolErrorResult(resp.Err), nil
		}
		if fq.Ack {
			a.pushBlocked.Store(false)
		}
		text := adaptercore.RenderFetchedMessages(resp.Messages, resp.Remaining, a.CurrentTopicName(), a.OriginTag)
		if observer != nil && len(resp.Messages) > 0 {
			if resp.LeaseToken == "" || len(resp.Members) != len(resp.Messages) || !ipc.FetchReceiptTrailerMatches(resp.ReceiptTrailer, resp.LeaseToken, resp.Members) {
				return toolErrorResult("fetch receipt trailer invalid; rows remain queued until reservation expiry"), nil
			}
			observer.token = resp.LeaseToken
			observer.members = slices.Clone(resp.Members)
			a.deliveryMu.Lock()
			if conn != a.currentConn() || !a.deliveryFetchAccepted {
				a.deliveryMu.Unlock()
				return toolErrorResult("broker reconnected during fetch; retry"), nil
			}
			if a.deliveryFetchObservers == nil {
				a.deliveryFetchObservers = map[string]*agyFetchObserver{}
			}
			a.deliveryFetchObservers[observer.token] = observer
			a.deliveryMu.Unlock()
			text += "\n\n" + resp.ReceiptTrailer
		}
		return adaptercore.TextResult(text), nil
	}
}

func (a *adapter) pollFetchReceipts() {
	type scanTask struct {
		token      string
		obs        *agyFetchObserver
		path       string
		offset     int64
		discarding bool
		members    []ipc.FetchReceiptMember
	}
	now := time.Now()
	a.deliveryMu.Lock()
	curConn := a.currentConn()
	var scans []scanTask
	var reports []*agyFetchObserver
	for token, o := range a.deliveryFetchObservers {
		if o.conn != curConn || !now.Before(o.deadline) {
			delete(a.deliveryFetchObservers, token)
			continue
		}
		if !o.confirmed {
			scans = append(scans, scanTask{
				token:      token,
				obs:        o,
				path:       o.path,
				offset:     o.offset,
				discarding: o.discarding,
				members:    o.members,
			})
			continue
		}
		if !o.reporting {
			o.reporting = true
			reports = append(reports, o)
		}
	}
	a.deliveryMu.Unlock()

	if len(scans) > 0 {
		type scanRes struct {
			task       scanTask
			newOffset  int64
			discarding bool
			ok         bool
		}
		results := make([]scanRes, len(scans))
		for i, s := range scans {
			discarding := s.discarding
			a.liveScanMu.Lock()
			newOffset, ok := scanAgyFetchReceipt(s.path, s.offset, &discarding, s.token, s.members)
			a.liveScanMu.Unlock()
			results[i] = scanRes{task: s, newOffset: newOffset, discarding: discarding, ok: ok}
		}
		wireVer := a.wireClientVersion()
		now = time.Now()
		a.deliveryMu.Lock()
		if a.receiptDiagnostics.HostVersion == "" && wireVer != "" {
			a.receiptDiagnostics.HostVersion = wireVer
		}
		curConn = a.currentConn()
		for _, r := range results {
			o := r.task.obs
			if a.deliveryFetchObservers[r.task.token] != o {
				continue
			}
			if o.conn != curConn || !now.Before(o.deadline) {
				delete(a.deliveryFetchObservers, r.task.token)
				continue
			}
			o.offset, o.discarding = r.newOffset, r.discarding
			if r.ok {
				o.confirmed = true
				a.receiptConfirmed("GENERIC")
			}
			if o.confirmed && !o.reporting {
				o.reporting = true
				reports = append(reports, o)
			}
		}
		a.deliveryMu.Unlock()
	}

	for _, o := range reports {
		ctx, cancel := context.WithTimeout(context.Background(), deliverWriteTimeout)
		err := o.conn.WriteJSONContext(ctx, ipc.AttemptResultMsg{
			Op:      ipc.OpAttemptResult,
			Token:   o.token,
			Outcome: "confirmed",
		})
		cancel()
		a.deliveryMu.Lock()
		o.reporting = false
		if err == nil && a.deliveryFetchObservers[o.token] == o {
			delete(a.deliveryFetchObservers, o.token)
			log.Printf("agy: fetch_receipt confirmed via transcript token=%s members=%d", o.token, len(o.members))
		}
		a.deliveryMu.Unlock()
	}
}

// scanAgyFetchReceipt scans Antigravity's transcript_full.jsonl (or
// transcript.jsonl) from offset for a completed GENERIC tool-result step whose
// content carries the exact matching fetch-receipt trailer. Uses the bounded
// streaming transcript scanner so oversized lines never OOM, incomplete lines
// retry from their start, and file shrinks clamp back to offset 0.
func scanAgyFetchReceipt(path string, offset int64, discarding *bool, token string, expected []ipc.FetchReceiptMember) (int64, bool) {
	if path == "" || token == "" || len(expected) == 0 {
		return offset, false
	}
	return scanReceiptRecords(path, offset, discarding, func(line []byte) bool {
		var rec agyTranscriptLine
		if json.Unmarshal(line, &rec) != nil || rec.Type != "GENERIC" || (rec.Status != "" && rec.Status != "DONE") {
			return false
		}
		return ipc.FetchReceiptTrailerMatches(strings.TrimRight(rec.Content, "\r\n"), token, expected)
	})
}

func (a *adapter) renderDeliveryBacklog(count int, items []ipc.QueuedItem, route string) string {
	text := adaptercore.RenderBacklogSummary(count, items, route)
	if a.fetchReceiptAccepted() {
		if count == 0 {
			return "0 message(s) fetchable now."
		}
		text = strings.Replace(text, "were held while no session was attached", "are fetchable now", 1)
	}
	return text
}
