package adaptercore

import (
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

// A bare attach that the broker resolves is remembered as its resolved
// identity, so a replay landing on a fresh broker re-binds the same topic
// explicitly instead of getting a picker and dropping the claim. A topic is
// remembered by id + group, never by name + group, which a fresh broker can't
// re-claim across groups; the DM by target, never by a "dm" name.
func TestBareAttachIsRememberedAsWhatItResolvedTo(t *testing.T) {
	bare := ipc.AttachReq{Op: ipc.OpAttach, CWD: "/proj"}

	tid := int64(281)
	got := ResolvedAttachReq(bare, ipc.AttachedMsg{OK: true, Name: "c3", Group: "work", ChatID: -200, TopicID: &tid})
	if got.TopicID == nil || *got.TopicID != 281 || got.Group != "work" || got.ChatID != -200 || got.Name != "" || got.Target != "" || got.CWD != "/proj" {
		t.Fatalf("bare→topic remembered %+v, want {TopicID:281 Group:work ChatID:-200 CWD:/proj} and no name", got)
	}

	got = ResolvedAttachReq(bare, ipc.AttachedMsg{OK: true, Name: "dm"})
	if got.Target != "dm" || got.Name != "" || got.TopicID != nil {
		t.Fatalf("bare→DM remembered %+v, want {Target:dm}", got)
	}

	// The web chat has no topic either; as a DM it would come back on another channel.
	got = ResolvedAttachReq(bare, ipc.AttachedMsg{OK: true, Channel: "web", ChatID: 42, Name: "web"})
	if got.Channel != "web" || got.Target != "" || got.Name != "" {
		t.Fatalf("bare→web remembered %+v, want {Channel:web}", got)
	}
}

func TestExplicitAttachIsRememberedVerbatim(t *testing.T) {
	explicit := ipc.AttachReq{Op: ipc.OpAttach, CWD: "/proj", Name: "feature-x", Group: "work"}
	if got := ResolvedAttachReq(explicit, ipc.AttachedMsg{OK: true, Name: "feature-x", Group: "work"}); got != explicit {
		t.Fatalf("remembered %+v, want the request itself", got)
	}
}
