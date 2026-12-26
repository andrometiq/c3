package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type deliveryFetchObserver struct {
	conn                             *ipc.Conn
	path, toolUseID, token           string
	members                          []ipc.FetchReceiptMember
	offset                           int64
	deadline                         time.Time
	discarding, confirmed, reporting bool
}

func (a *adapter) confirmDeliveryAcceptance(conn *ipc.Conn, ack *ipc.DeliveryAcceptance) error {
	if !a.deliveryAccepted.Load() {
		return nil
	}
	var modes []string
	for _, mode := range []string{"channel", "inbox", "fetch_receipt"} {
		if ack.HasMode(mode) {
			modes = append(modes, mode)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if conn != nil && a.eventPushFactsConn.Load() == conn {
		inTurn := a.reportedInTurn(conn)
		a.liveMu.Lock()
		a.deliveryLastInTurn = inTurn
		a.liveMu.Unlock()
		return conn.WriteJSONContext(ctx, ipc.DeliveryReportMsg{Op: ipc.OpDeliveryReport, Accepted: modes, AcceptedCapabilities: []string{"event_push_renders:1"}, Live: a.deliveryReportFacts(conn), InTurn: inTurn})
	}
	return conn.WriteJSONContext(ctx, struct {
		Op       ipc.Op   `json:"op"`
		Accepted []string `json:"accepted"`
	}{ipc.OpDeliveryReport, modes})
}

func (a *adapter) deliveryFetchEligible() bool {
	if a.deliveryHostReason() != "" {
		return false
	}
	_, readable := transcriptOffset(a.livePath())
	return readable
}

func (a *adapter) fetchReceiptAccepted() bool {
	a.liveMu.Lock()
	defer a.liveMu.Unlock()
	return a.deliveryAccepted.Load() && a.deliveryFetchAccepted
}

func (a *adapter) attemptFetch(ctx context.Context, req *mcp.CallToolRequest, fq ipc.FetchQueueReq) (string, error) {
	conn := a.CurrentConn()
	if conn == nil {
		return "", errors.New("broker reconnecting — retry fetch_queue in a moment")
	}
	var observer *deliveryFetchObserver
	if fq.Ack {
		id, _ := req.Params.Meta["claudecode/toolUseId"].(string)
		path := a.livePath()
		offset, readable := transcriptOffset(path)
		if id == "" || !readable {
			return "", errors.New("fetch receipt observation unavailable; retry or use ack:false to peek")
		}
		a.liveMu.Lock()
		if len(a.deliveryFetchObservers)+a.deliveryFetchPreparing >= maxLiveReadbacks {
			a.liveMu.Unlock()
			return "", errors.New("fetch receipt observation limit reached; retry later")
		}
		a.deliveryFetchPreparing++
		a.liveMu.Unlock()
		defer func() { a.liveMu.Lock(); a.deliveryFetchPreparing--; a.liveMu.Unlock() }()
		observer = &deliveryFetchObserver{conn: conn, path: path, offset: offset, toolUseID: id, deadline: time.Now().Add(60 * time.Second)}
		fq.Lease = json.RawMessage("true")
	}
	fq.Op, fq.ID = ipc.OpFetchQueue, strconv.FormatUint(a.NextID.Add(1), 10)
	ch := make(chan ipc.FetchQueueResp, 1)
	a.FetchMu.Lock()
	a.Fetches[fq.ID] = ch
	a.FetchMu.Unlock()
	defer func() { a.FetchMu.Lock(); delete(a.Fetches, fq.ID); a.FetchMu.Unlock() }()
	if err := conn.WriteJSONContext(ctx, fq); err != nil {
		return "", errors.New("fetch broker write failed")
	}
	select {
	case <-ctx.Done():
		return "", errors.New("canceled")
	case <-time.After(60 * time.Second):
		return "", errors.New("fetch_queue timeout")
	case resp := <-ch:
		if resp.Err != "" {
			return "", errors.New(resp.Err)
		}
		text := adaptercore.RenderFetchedMessages(resp.Messages, resp.Remaining, a.CurrentTopicName(), a.OriginTag)
		if observer != nil && len(resp.Messages) > 0 {
			if resp.LeaseToken == "" || len(resp.Members) != len(resp.Messages) || !fetchReceiptTrailerMatches(resp.ReceiptTrailer, resp.LeaseToken, resp.Members) {
				return "", errors.New("fetch receipt trailer invalid; rows remain queued until reservation expiry")
			}
			observer.token, observer.members = resp.LeaseToken, slices.Clone(resp.Members)
			a.liveMu.Lock()
			if conn != a.CurrentConn() || !a.deliveryFetchAccepted {
				a.liveMu.Unlock()
				return "", errors.New("broker reconnected during fetch; retry")
			}
			if a.deliveryFetchObservers == nil {
				a.deliveryFetchObservers = map[string]*deliveryFetchObserver{}
			}
			a.deliveryFetchObservers[observer.token] = observer
			a.liveMu.Unlock()
			text += "\n\n" + resp.ReceiptTrailer
		}
		return text, nil
	}
}

// Run on the existing shared receipt ticker. Fetch observers are bound to the
// original socket and never adopted or resent after a reconnect.
func (a *adapter) pollFetchReceipts() {
	a.liveMu.Lock()
	var reports []*deliveryFetchObserver
	for token, o := range a.deliveryFetchObservers {
		if o.conn != a.CurrentConn() || !time.Now().Before(o.deadline) {
			delete(a.deliveryFetchObservers, token)
			continue
		}
		if !o.confirmed {
			a.liveScanMu.Lock()
			o.offset, o.confirmed = scanReceiptRecords(o.path, o.offset, &o.discarding, func(line []byte) bool { return fetchToolReceipt(line, o.toolUseID, o.token, o.members) })
			a.liveScanMu.Unlock()
		}
		if o.confirmed && !o.reporting && time.Now().Before(o.deadline) {
			a.receiptConfirmed("user/tool_result")
			o.reporting = true
			reports = append(reports, o)
		}
	}
	a.liveMu.Unlock()
	for _, o := range reports {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := o.conn.WriteJSONContext(ctx, ipc.AttemptResultMsg{Op: ipc.OpAttemptResult, Token: o.token, Outcome: "confirmed"})
		cancel()
		a.liveMu.Lock()
		o.reporting = false
		if err == nil && a.deliveryFetchObservers[o.token] == o {
			delete(a.deliveryFetchObservers, o.token)
		}
		a.liveMu.Unlock()
	}
}

func fetchReceiptTrailerMatches(text, token string, expected []ipc.FetchReceiptMember) bool {
	return ipc.FetchReceiptTrailerMatches(text, token, expected)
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

func fetchToolReceipt(line []byte, toolUseID, token string, expected []ipc.FetchReceiptMember) bool {
	if toolUseID == "" {
		return false
	}
	var entry struct {
		Type    string `json:"type"`
		Message struct {
			Content []json.RawMessage `json:"content"`
		} `json:"message"`
	}
	if json.Unmarshal(line, &entry) != nil || entry.Type != "user" {
		return false
	}
	for _, raw := range entry.Message.Content {
		var block struct {
			Type    string          `json:"type"`
			ID      string          `json:"tool_use_id"`
			IsError json.RawMessage `json:"is_error"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(raw, &block) != nil || block.Type != "tool_result" || block.ID != toolUseID || (len(block.IsError) != 0 && string(block.IsError) != "false") {
			continue
		}
		var text string
		if json.Unmarshal(block.Content, &text) != nil {
			var parts []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if json.Unmarshal(block.Content, &parts) != nil {
				continue
			}
			var texts []string
			valid := true
			for _, part := range parts {
				if part.Type != "text" {
					valid = false
					break
				}
				texts = append(texts, part.Text)
			}
			if !valid {
				continue
			}
			text = strings.Join(texts, "\n")
		}
		if fetchReceiptTrailerMatches(text, token, expected) {
			return true
		}
	}
	return false
}
