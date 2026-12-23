package t3

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestUploadHandsOverAFileWithoutTheKey(t *testing.T) {
	const signed = "/api/attachments/upload/s1gned"
	for name, test := range map[string]struct {
		mimeType string
		size     int
		status   int
		want     string // the type T3 is told, or a part of the error
	}{
		"a picture":           {"image/png", 9, http.StatusNoContent, "image"},
		"a large picture":     {"image/png", 10<<20 + 1, http.StatusNoContent, "file"},
		"a text":              {"text/plain", 9, http.StatusNoContent, "file"},
		"nothing":             {"text/plain", 0, http.StatusNoContent, ErrTooLarge.Error()},
		"too much":            {"text/plain", 50<<20 + 1, http.StatusNoContent, ErrTooLarge.Error()},
		"T3 refuses the data": {"text/plain", 9, http.StatusForbidden, "HTTP 403"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			var asked map[string]any
			fake.serves(func(s *socket, id, method string, payload map[string]any) {
				asked = payload
				s.exit(id, fmt.Sprintf(`{"_tag":"Success","value":{"attachmentId":"pending-1","relativeUrl":%q,"expiresAt":1}}`, signed))
			})
			received := 0
			fake.answers(func(path string, w http.ResponseWriter, r *http.Request) bool {
				if path != signed {
					return false
				}
				if r.Header.Get("Authorization") != "" || r.Header.Get("Content-Type") != test.mimeType {
					t.Errorf("headers %v", r.Header)
				}
				data, _ := io.ReadAll(r.Body)
				received = len(data)
				w.WriteHeader(test.status)
				return true
			})
			fake.giveKey(30 * day)
			client := fake.run()
			eventually(t, "a connection", client.isConnected)
			file, err := client.Upload(t.Context(), "a.bin", test.mimeType, make([]byte, test.size))
			if err != nil {
				if !strings.Contains(err.Error(), test.want) || test.status != http.StatusNoContent && !errors.As(err, new(*CallError)) || strings.Contains(err.Error(), "s1gned") {
					t.Errorf("error %v", err)
				}
				return
			}
			if file.Type != test.want || asked["type"] != test.want || file.ID != "pending-1" || received != test.size {
				t.Errorf("uploaded %+v (%d bytes), asked %v", file, received, asked)
			}
		})
	}
}

func TestFolderOfAThread(t *testing.T) {
	fake := newFakeT3(t)
	fake.answers(func(path string, w http.ResponseWriter, _ *http.Request) bool {
		if path != "/api/projects" {
			return false
		}
		_, _ = io.WriteString(w, `{"projects":[{"id":"project:1","workspaceRoot":"/work/one"},{"id":"project:2","workspaceRoot":"/work/two"}]}`)
		return true
	})
	fake.giveKey(30 * day)
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	for want, thread := range map[string]Thread{
		"/work/two":  {ID: "a", ProjectID: "project:2"},
		"/work/tree": {ID: "b", ProjectID: "project:2", WorktreePath: "/work/tree"},
		"":           {ID: "c", ProjectID: "project:3"},
	} {
		folder, err := client.Folder(t.Context(), thread)
		if folder != want || (err == nil) != (want != "") {
			t.Errorf("%s: %q, %v", thread.ID, folder, err)
		}
	}
}
