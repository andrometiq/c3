package broker

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/osutil"
)

type upgradeRegistry struct {
	beforeAckRemoval func() // deterministic reconnect/ack regression seam
	mu               sync.Mutex
	notices          map[string]string
	installed        func() (buildidentity.Installed, error) // configured before serving; nil uses production discovery
}

// Option configures dependencies before a broker starts its workers.
type Option func(*Broker)

// WithInstalledAdapterLookup replaces PATH lookup and executable inspection.
// A zero Installed value with no error means discovery is disabled. Callers
// must configure the dependency at construction, before serving connections.
func WithInstalledAdapterLookup(lookup func() (buildidentity.Installed, error)) Option {
	return func(b *Broker) { b.upgrades.installed = lookup }
}

func (b *Broker) installedAdapter(cli string) (buildidentity.Installed, error) {
	if b.upgrades.installed != nil {
		return b.upgrades.installed()
	}
	switch cli {
	case "claude":
		return buildidentity.Claude()
	case "agy":
		return buildidentity.Agy()
	default:
		return buildidentity.Installed{}, nil
	}
}
func (b *Broker) prepareUpgrade(hello ipc.HelloMsg, stub *Stub, ack *ipc.HelloAckMsg) string {
	ack.Build = buildidentity.Current()
	if hello.CLI != "claude" && hello.CLI != "agy" {
		return ""
	}
	installed, err := b.installedAdapter(hello.CLI)
	if err != nil {
		// Inspection failure must never authorize exec, but a disabled or old
		// adapter still needs the reconnect notice. Only the broker id is known.
		if hello.Build == "" || hello.UpgradeDisabled {
			return ack.Build
		}
		return ""
	}
	if installed.Build == "" {
		return ""
	}
	if hello.Build == "" {
		return installed.Build
	}
	if installed.Build == hello.Build {
		return ""
	}
	if hello.UpgradeDisabled || hello.ResumeContract == "" || hello.ResumeContract != installed.Contract {
		return installed.Build
	}
	ack.Upgrade = &ipc.UpgradeHint{Path: installed.Path, Build: installed.Build}
	stub.SetUpgradeTargetBuild(installed.Build)
	log.Printf("upgrade hint sent conn=%d from=%s to=%s", stub.ConnID, hello.Build, installed.Build)
	return ""
}
func (b *Broker) sendUpgradeNotice(stub *Stub, build string) {
	key := stub.identity().String() + ":" + stub.CWD
	b.upgrades.mu.Lock()
	b.upgrades.loadNotices()
	isSent := b.upgrades.notices[key] == build
	b.upgrades.notices[key] = build // before the sending: a session can have two connections
	b.upgrades.mu.Unlock()
	if isSent {
		return
	}
	// Outside the lock: a session that doesn't read must not hold up the others.
	isSent = b.sendSystemEventTo(stub, &c3types.SystemEvent{Source: "c3-broker", Title: "C3 adapter update", Message: fmt.Sprintf("C3 was updated to %s. This session still runs the previous adapter: run /mcp and reconnect c3 (or restart the session) to switch.", build)})
	b.upgrades.mu.Lock()
	defer b.upgrades.mu.Unlock()
	if isSent {
		log.Printf("upgrade fallback notice sent conn=%d", stub.ConnID)
	} else if b.upgrades.notices[key] == build {
		delete(b.upgrades.notices, key)
	}
	if err := b.upgrades.saveNotices(); err != nil { // after a failure too: another notice may have saved the mark
		log.Printf("upgrade notice persistence: %v", err)
	}
}
func (b *Broker) upgradeStale(s *Stub) bool {
	if s.CLI != "claude" && s.CLI != "agy" {
		return false
	}
	installed, err := b.installedAdapter(s.CLI)
	return err == nil && installed.Build != "" && installed.Build != s.Build
}

func upgradeNoticePath() string {
	return filepath.Join(filepath.Dir(HealthFilePath()), "upgrade-notices.json")
}

// Called under the registry mutex. Reuse the broker's state directory and an
// atomic rename so an ordinary broker bounce does not repeat an old notice.
func (u *upgradeRegistry) loadNotices() {
	if u.notices != nil {
		return
	}
	u.notices = map[string]string{}
	raw, err := os.ReadFile(upgradeNoticePath())
	if err == nil {
		_ = json.Unmarshal(raw, &u.notices)
	}
	if u.notices == nil {
		u.notices = map[string]string{}
	}
}
func (u *upgradeRegistry) saveNotices() error {
	path := upgradeNoticePath()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	data, err := json.Marshal(u.notices)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".upgrade-notices-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	return osutil.SyncDir(filepath.Dir(path))
}
