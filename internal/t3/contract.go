package t3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/version"
)

const (
	protocolVersion = 2
	oldestVersion   = "0.1.17" // an older T3 runs the third blocked command by itself instead of asking
)

// scopes is all the key may do: read threads, and send to them.
var scopes = []string{"orchestration:operate", "orchestration:read"}

var (
	errUnreadable = errors.New("t3: T3 sent something C3 can't read")
	errRights     = errors.New("t3: the key doesn't have exactly the rights C3 asks for")
	errOtherT3    = errors.New("t3: the T3 at this address isn't the one that made C3's key")
	errStranger   = errors.New("t3: the program at T3's address isn't known to be this user's, so C3 sent it nothing")
)

// Incompatible means nothing may be delivered to this T3.
type Incompatible struct{ Version, Reason string }

func (e *Incompatible) Error() string {
	return fmt.Sprintf("t3: T3 %q doesn't fit this C3: %s", e.Version, e.Reason)
}

// Feature is something C3 does with T3 that stops alone when T3 lacks what it needs.
type Feature string

const (
	Delivery     Feature = "delivery"   // chat messages into the thread
	Forwarding   Feature = "forwarding" // whose turn it is, and its answer to chat
	Approvals    Feature = "approvals"
	Questions    Feature = "questions"
	Blocked      Feature = "blocked" // commands Claude's own check refused
	Notices      Feature = "notices" // retries, failures, and a finished compaction
	Stop         Feature = "stop"
	FreshContext Feature = "fresh context"
	Attachments  Feature = "attachments"
	ForceStop    Feature = "force stop"
	Sessions     Feature = "sessions" // one terminal session goes on in a thread
)

var capabilities = map[string]Feature{"threadStop": Stop, "freshContext": FreshContext, "attachmentUploads": Attachments, "threadForceStop": ForceStop}

// records says what each record is for and which fields that needs. A path goes through objects and every
// entry of a list; "?" marks a field that may be null, "~" one that may be left out.
var records = map[string]struct {
	feature Feature
	decode  func(json.RawMessage) (any, error)
	needs   string
}{
	"thread":          {Delivery, as[Thread], "id title runtimeMode modelSelection.instanceId modelSelection.model archivedAt? deletedAt?"},
	"run":             {Delivery, as[Run], "id ordinal status userMessageId"},
	"message":         {Forwarding, as[Message], "id runId? role createdBy text delegatedCompletion~.parentRunId notification~.source.kind"},
	"request":         {Approvals, as[Request], "id kind status responseCapability.type nativeRequestRef?"},
	"provider thread": {Forwarding, as[ProviderThread], "id pendingBackgroundTasks~.taskId pendingBackgroundTasks~.kind"},

	"item/":                   {Forwarding, as[TurnItem], "type"},
	"item/user_message":       {Forwarding, as[TurnItem], "id runId? messageId"},
	"item/assistant_message":  {Forwarding, as[TurnItem], "id runId? ordinal status text"},
	"item/notification":       {Forwarding, as[TurnItem], "id runId? source.kind"},
	"item/dynamic_tool":       {Forwarding, as[TurnItem], "id runId? status toolName? nativeItemRef? input?"},
	"item/command_execution":  {Blocked, as[TurnItem], "id runId? status input"},
	"item/approval_request":   {Approvals, as[TurnItem], "id runId? status requestId requestKind nativeItemRef?"},
	"item/user_input_request": {Questions, as[TurnItem], "id runId? status requestId questions.id questions.question questions.options.label"},
	"item/secret_request":     {Questions, as[TurnItem], "id"},
	"item/subagent":           {Forwarding, as[TurnItem], "id runId? status startedAt? completedAt? childThreadId?"},
	"item/file_change":        {Blocked, as[TurnItem], "id"},
	"item/web_search":         {Blocked, as[TurnItem], "id"},
	"item/compaction":         {Notices, as[TurnItem], "id status ordinal"},
	"item/proposed_plan":      {Notices, as[TurnItem], "id runId?"},
	"item/error":              {Notices, as[TurnItem], "id runId? status failure.class failure.message retry~.attempt"},

	"item/run_interrupt_request": {Notices, as[TurnItem], "id runId?"}, // somebody stopped the turn
}

// unusedItems are turn items that are no steps of the agent's. One that isn't here or in records may be, also in a newer T3.
var unusedItems = strings.Fields("checkpoint run_interrupt_result system_notice handoff fork thread_created link_request handoff_request feedback_request")

func hasField(value any, path []string) bool {
	if len(path) == 0 {
		return true
	}
	if list, isList := value.([]any); isList {
		return !slices.ContainsFunc(list, func(entry any) bool { return !hasField(entry, path) })
	}
	object, _ := value.(map[string]any)
	field, present := object[strings.TrimRight(path[0], "?~")]
	switch {
	case strings.HasSuffix(path[0], "?"):
		return present
	case field == nil:
		return strings.HasSuffix(path[0], "~")
	}
	return hasField(field, path[1:])
}

// Contract is what the connected T3 offers: its version, and the features that are off.
type Contract struct {
	mu      sync.Mutex
	version string
	off     map[Feature]string
}

// Offers returns the version of the T3 last connected, and what each feature that is off misses. One
// stays off until T3's version changes.
func (c *Contract) Offers() (version string, off map[Feature]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.version, maps.Clone(c.off)
}

// TurnOff notes that T3 lacks what a feature needs, if only a try could tell.
func (c *Contract) TurnOff(feature Feature, missing string) { c.turnOff(feature, missing) }

func (c *Contract) turnOff(feature Feature, missing string) Feature {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.off[feature] = missing
	return feature
}

// checkServer reads what T3 says about itself, which takes no key.
func (c *Contract) checkServer(ctx context.Context, server Server) error {
	var about struct {
		ServerVersion                string
		OrchestrationProtocolVersion int
		Capabilities                 map[string]any
	}
	if err := server.get(ctx, "/.well-known/t3/environment", Token{}, &about); err != nil {
		return err
	}
	c.mu.Lock()
	if c.off == nil || c.version != about.ServerVersion {
		c.version, c.off = about.ServerVersion, map[Feature]string{}
	}
	c.mu.Unlock()
	if about.OrchestrationProtocolVersion != protocolVersion {
		return &Incompatible{about.ServerVersion, "it speaks another protocol"}
	}
	if version.Compare(about.ServerVersion, oldestVersion) < 0 {
		return &Incompatible{about.ServerVersion, "C3 needs " + oldestVersion + " or newer"}
	}
	for name, feature := range capabilities {
		if about.Capabilities[name] != true {
			c.turnOff(feature, "capability: "+name)
		}
	}
	return nil
}

// Server is the address of a T3 server on this machine, like http://127.0.0.1:3773.
type Server string

// address refuses any other machine: the key travels in the open, so it must not leave this one.
func (s Server) address(scheme, path string) (string, error) {
	base, err := url.Parse(string(s))
	if err != nil || base.Scheme != "http" || base.Hostname() != "localhost" && !net.ParseIP(base.Hostname()).IsLoopback() {
		return "", errors.New("t3: the server must be an http address on this machine")
	}
	return scheme + "://" + base.Host + path, nil
}

// environmentID is T3's name for itself, which it keeps for as long as its folder lives.
func (s Server) environmentID(ctx context.Context) (string, error) {
	var about struct{ EnvironmentID string }
	err := s.get(ctx, "/.well-known/t3/environment", Token{}, &about)
	if err == nil && about.EnvironmentID == "" {
		err = errUnreadable
	}
	return about.EnvironmentID, err
}

// checkKey asks T3 whether it accepts the key, and that it lets C3 do what it needs and no more.
func (s Server) checkKey(ctx context.Context, token Token) error {
	var session struct {
		Authenticated       bool
		Scopes, Permissions []string
	}
	if err := s.get(ctx, "/api/auth/session", token, &session); err != nil {
		return err
	}
	if !session.Authenticated {
		return ErrKeyRefused
	}
	if session.Permissions != nil { // all of them; Scopes leaves out those that old clients don't know
		session.Scopes = session.Permissions
	}
	if slices.Sort(session.Scopes); !slices.Equal(session.Scopes, scopes) {
		return errRights
	}
	return nil
}

// dialOwn is how every connection to T3 begins: nothing is sent, the key least of all, before checkPeer
// has looked at this very connection.
func dialOwn(ctx context.Context, network, address string) (net.Conn, error) {
	connection, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	if err := checkPeer(ctx, connection); err != nil {
		_ = connection.Close()
		return nil, err
	}
	return connection, nil
}

func pause(ctx context.Context, delay time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(delay):
	}
}

// httpClient uses no proxy and follows no redirect, so the key goes to T3 and nowhere else.
var httpClient = &http.Client{
	Timeout:       10 * time.Second,
	Transport:     &http.Transport{DialContext: dialOwn},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// get reads JSON from T3. What T3 answers is never quoted in an error.
func (s Server) get(ctx context.Context, path string, token Token, answer any) error {
	address, err := s.address("http", path)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return err
	}
	request.Header = token.header()
	request.Header.Set("X-T3-Orchestration-Protocol", fmt.Sprint(protocolVersion))
	response, err := httpClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return refusal(response)
	}
	if json.NewDecoder(io.LimitReader(response.Body, 32<<20)).Decode(answer) != nil {
		return errUnreadable
	}
	return nil
}

func refusal(response *http.Response) error {
	switch response.StatusCode {
	case http.StatusUnauthorized:
		return ErrKeyRefused
	case http.StatusUpgradeRequired:
		return &Incompatible{"unknown", "it speaks another protocol"}
	}
	return fmt.Errorf("t3: T3 answered HTTP %d", response.StatusCode) // 503 while it starts
}
