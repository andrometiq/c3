package t3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
)

// ErrTooLarge means T3 takes no file of this size.
var ErrTooLarge = errors.New("t3: the file is larger than T3 takes")

// images are the types T3 shows to the agent as pictures; it hands over any other as a file to open.
var images = []string{"image/gif", "image/jpeg", "image/png", "image/webp"}

// Attachment is an uploaded file as a message names it.
type Attachment struct {
	Type      string `json:"type"`
	ID        string `json:"id"`
	Name      string `json:"name"`
	MIMEType  string `json:"mimeType"`
	SizeBytes int    `json:"sizeBytes"`
}

// Upload hands T3 a file for a message that is sent next.
func (c *Client) Upload(ctx context.Context, name, mimeType string, data []byte) (Attachment, error) {
	file, limit := Attachment{Type: "file", Name: name, MIMEType: mimeType, SizeBytes: len(data)}, 50<<20
	if slices.Contains(images, mimeType) && len(data) <= 10<<20 {
		file.Type = "image"
	}
	if len(data) == 0 || len(data) > limit {
		return file, ErrTooLarge
	}
	var place struct{ AttachmentID, RelativeURL string }
	ask := map[string]any{"type": file.Type, "name": file.Name, "mimeType": file.MIMEType, "sizeBytes": file.SizeBytes}
	if err := c.Call(ctx, "attachments.createUploadUrl", ask, &place); err != nil {
		return file, err
	}
	file.ID = place.AttachmentID
	conn, err := c.connected()
	if err != nil {
		return file, err
	}
	address, err := conn.server.address("http", place.RelativeURL)
	if err != nil {
		return file, err
	}
	// The address is signed, so whoever has it can upload; it stays out of every error.
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(data))
	if err != nil {
		return file, errUnreadable
	}
	request.Header.Set("Content-Type", mimeType)
	response, err := httpClient.Do(request)
	if err != nil {
		return file, errors.New("t3: the upload didn't reach T3")
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return file, &CallError{Method: fmt.Sprintf("an upload with HTTP %d", response.StatusCode)}
	}
	return file, nil
}

// Shell is what T3's own list shows.
type Shell struct {
	Projects []Project
	Threads  []ThreadShell
}

type Project struct {
	ID, WorkspaceRoot     string
	DefaultModelSelection *Model
	ArchivedAt, DeletedAt string
}

type Model struct {
	InstanceID string   `json:"instanceId"`
	Model      string   `json:"model"`
	Options    []Option `json:"options,omitempty"`
}

// Option is a setting that somebody chose for a model, such as its effort. Its value is a string or a bool.
type Option struct {
	ID    string `json:"id"`
	Value any    `json:"value"`
}

type ThreadShell struct {
	ID, ProjectID, Title, WorktreePath string
	ModelSelection                     Model
	LatestUserMessageAt, CreatedAt     string // in a form that sorts by time
	Lineage                            struct {
		RelationshipToParent   string
		SideChat, WorkflowStep bool
	}
}

// Shell reads T3's list, without the threads that are done for long.
func (c *Client) Shell(ctx context.Context) (shell Shell, err error) {
	conn, err := c.connected()
	if err == nil {
		err = conn.server.get(ctx, "/api/orchestration/shell?omitOlderSettled=1&omitIdleSubagents=1", conn.token, &shell)
	}
	return shell, err
}

// Folder is where a thread's agent works: its own copy of the project, or the project itself.
func (c *Client) Folder(ctx context.Context, thread Thread) (string, error) {
	if thread.WorktreePath != "" {
		return thread.WorktreePath, nil
	}
	conn, err := c.connected()
	if err != nil {
		return "", err
	}
	var known struct{ Projects []Project }
	if err := conn.server.get(ctx, "/api/projects", conn.token, &known); err != nil {
		return "", err
	}
	for _, project := range known.Projects {
		if project.ID == thread.ProjectID {
			return project.WorkspaceRoot, nil
		}
	}
	return "", fmt.Errorf("t3: T3 doesn't list the project of thread %s", thread.ID)
}

// ProcessAmong returns the one of pids that is the T3 this client is connected to.
func (c *Client) ProcessAmong(ctx context.Context, pids []int) (int, error) {
	conn, err := c.connected()
	if err != nil {
		return 0, err
	}
	return conn.server.ProcessAmong(ctx, pids)
}
