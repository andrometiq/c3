package telegram

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/osutil"
)

// sentPoll is where a poll of ours went: Telegram's results name only the poll.
type sentPoll struct {
	PollID    string `json:"poll_id"`
	ChatID    int64  `json:"chat_id"`
	TopicID   *int64 `json:"topic_id,omitempty"`
	MessageID int64  `json:"message_id"`
}

// owner is who a result counts as from. In a private chat that is the user, whom the inbound gate
// knows; in a group the gate goes by the chat.
func (p sentPoll) owner() int64 { return max(p.ChatID, 0) }

const maxSentPolls = 1000

// sentPolls remembers our newest polls, also over a restart, as votes come in for days.
type sentPolls struct {
	path  string // "" keeps them in memory only
	mu    sync.Mutex
	polls []sentPoll // the oldest first
}

func loadSentPolls(channelName string) (*sentPolls, error) {
	dir, _ := c3dir.State()
	s := &sentPolls{path: filepath.Join(dir, channelName+"-polls.json")}
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &s.polls)
	}
	return s, err
}

func (s *sentPolls) Add(poll sentPoll) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.polls = append(s.polls, poll)
	s.polls = slices.Delete(s.polls, 0, max(len(s.polls)-maxSentPolls, 0))
	if s.path == "" {
		return nil
	}
	data, err := json.Marshal(s.polls)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	return osutil.WriteFileAtomic(s.path, data, 0o600)
}

func (s *sentPolls) Get(pollID string) (sentPoll, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := slices.IndexFunc(s.polls, func(poll sentPoll) bool { return poll.PollID == pollID }); i >= 0 {
		return s.polls[i], true
	}
	return sentPoll{}, false
}
