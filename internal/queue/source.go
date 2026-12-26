package queue

import (
	"bufio"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/intake"
)

type sourceKey struct {
	channel  string
	chatID   int64
	hasTopic bool
	topicID  int64
	updateID int64
}

func makeSourceKey(s *intake.Source) sourceKey {
	k := sourceKey{
		channel:  s.Channel,
		chatID:   s.ChatID,
		updateID: s.UpdateID,
	}
	if s.TopicID != nil {
		k.hasTopic = true
		k.topicID = *s.TopicID
	}
	return k
}

// AppendTrackedSource carries private provenance alongside the public payload.
func (s *Store) AppendTrackedSource(rk RouteKey, in *c3types.Inbound, source *intake.Source, voicePending ...string) (string, error) {
	return s.appendTracked(rk, in, "", voicePending, source, nil)
}

// firstSourceLocked resolves source conflicts from the in-memory live-source
// index instead of opening sibling routes' .jsonl files (which conflicts with
// concurrent os.Rename on Windows). Caller holds s.sourceMu.
func (s *Store) firstSourceLocked(source *intake.Source) *intake.Source {
	source = source.Clone()
	key := makeSourceKey(source)
	routes := make([]string, 0, len(s.routeSources))
	for name := range s.routeSources {
		routes = append(routes, name)
	}
	sort.Strings(routes)
	for _, name := range routes {
		first, ok := s.routeSources[name][key]
		if !ok {
			continue
		}
		if !reflect.DeepEqual(first, source) {
			topic := "null"
			if source.TopicID != nil {
				topic = strconv.FormatInt(*source.TopicID, 10)
			}
			log.Printf("queue: source conflict channel=%s chat_id=%d topic_id=%s update_id=%d message_id=%d first_message_id=%d; keeping first",
				source.Channel, source.ChatID, topic, source.UpdateID, source.MessageID, first.MessageID)
		}
		return first.Clone()
	}
	return source
}

func (s *Store) recordRouteSourceLocked(routeFile string, source *intake.Source) {
	if source == nil {
		return
	}
	m := s.routeSources[routeFile]
	if m == nil {
		m = map[sourceKey]*intake.Source{}
		s.routeSources[routeFile] = m
	}
	k := makeSourceKey(source)
	if _, exists := m[k]; !exists {
		m[k] = source.Clone()
	}
}

func (s *Store) setRouteSources(routeFile string, lines []storedInbound) {
	m := make(map[sourceKey]*intake.Source)
	for _, in := range lines {
		if in.Channel == corruptSentinel || in.Source == nil {
			continue
		}
		k := makeSourceKey(in.Source)
		if _, exists := m[k]; !exists {
			m[k] = in.Source.Clone()
		}
	}
	s.sourceMu.Lock()
	defer s.sourceMu.Unlock()
	if len(m) == 0 {
		delete(s.routeSources, routeFile)
	} else {
		s.routeSources[routeFile] = m
	}
}

func (s *Store) clearRouteSources(routeFile string) {
	s.sourceMu.Lock()
	defer s.sourceMu.Unlock()
	delete(s.routeSources, routeFile)
}

// loadSourcesFromDisk scans live *.jsonl files at startup (before route workers
// run) to seed the in-memory live-source index.
func (s *Store) loadSourcesFromDisk() {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	loaded := make(map[string]map[sourceKey]*intake.Source)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".jsonl") {
			continue
		}
		m := loadSourcesInFile(filepath.Join(s.dir, entry.Name()))
		if len(m) > 0 {
			loaded[strings.TrimSuffix(entry.Name(), ".jsonl")] = m
		}
	}
	s.sourceMu.Lock()
	s.routeSources = loaded
	s.sourceMu.Unlock()
}

func loadSourcesInFile(path string) map[sourceKey]*intake.Source {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	m := make(map[sourceKey]*intake.Source)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	for sc.Scan() {
		var row struct {
			Source *intake.Source `json:"_c3_source"`
		}
		if json.Unmarshal(sc.Bytes(), &row) == nil && row.Source != nil {
			k := makeSourceKey(row.Source)
			if _, exists := m[k]; !exists {
				m[k] = row.Source.Clone()
			}
		}
	}
	return m
}

// AppendTrackedIntake carries an owned attachment-state snapshot with provenance.
func (s *Store) AppendTrackedIntake(rk RouteKey, in *c3types.Inbound, source *intake.Source, states intake.AttachmentsState, voicePending ...string) (string, error) {
	return s.appendTracked(rk, in, "", voicePending, source, states)
}

// AppendArrived is AppendTrackedIntake for a message that just came in. It returns
// the whole stored row, which spares the caller a read of the file.
func (s *Store) AppendArrived(rk RouteKey, in *c3types.Inbound, source *intake.Source, states intake.AttachmentsState, voicePending ...string) (TrackedInbound, error) {
	return s.appendTrackedPrepared(rk, in, "", voicePending, source, states, nil)
}

// OriginTap marks a tap on one of the agent's buttons, stored as a message.
const OriginTap = "tap"

func (s *Store) AppendTap(rk RouteKey, in *c3types.Inbound) error {
	_, err := s.appendTracked(rk, in, "", nil, nil, nil, OriginTap)
	return err
}

func (s *Store) AppendDrainedIntake(rk RouteKey, in *c3types.Inbound, sourceRecordID string, source *intake.Source, states intake.AttachmentsState) (string, error) {
	return s.appendTracked(rk, in, sourceRecordID, nil, source, states, "drain")
}

// Legacy rows can still describe attachment indices without provider identity.
func attachmentSource(source *intake.Source, in *c3types.Inbound) *intake.Source {
	if source != nil || in == nil {
		return source
	}
	source = &intake.Source{}
	for _, att := range in.Attachments {
		source.Attachments = append(source.Attachments, intake.SourceAttachment{Kind: att.Kind, FileID: att.FileID})
	}
	return source
}

func storedAttachmentsState(in storedInbound) intake.AttachmentsState {
	if in.AttachmentsState != nil {
		return in.AttachmentsState.Clone()
	}
	return intake.NewAttachmentsState(attachmentSource(in.Source, &in.Inbound), in.VoicePending)
}
