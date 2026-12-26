// c3-broker is the C3 daemon and operational tool. Subcommands:
//
//	c3-broker             (default) — run as daemon
//	c3-broker setup       — interactive config; calls Telegram getMe; writes mappings.json
//	c3-broker status      — read-only health check
//	c3-broker web link    — mint a web login link and deliver it by Telegram DM
//	c3-broker validate    — parse + validate mappings.json
//	c3-broker reload-config — re-read mappings.json without dropping live claims (running broker only)
//	c3-broker install-codex-shim — install Codex launcher symlinks
//	c3-broker install-claude-shim — install Claude Code launcher wrapper
//	c3-broker uninstall-claude-shim — remove the installed Claude Code wrapper
//	c3-broker update [--check] — install the latest GitHub release (checksum-verified atomic swap)
//	c3-broker restart — bounce the broker to trigger adapter upgrade hints
//	c3-broker version — print this binary's build version
//
// Singleton-per-machine via flock on $XDG_RUNTIME_DIR/c3-broker.pid (or
// fallback). Spawned by adapters via exec.Command + setsid; runs until its
// parent process group is killed or it receives SIGTERM/SIGINT.
package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/channel/telegram"
	webchannel "github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/osutil"
	"github.com/Andrometiq/c3/internal/plugin"
	"github.com/Andrometiq/c3/internal/plugin/builtins/stt"
	"github.com/Andrometiq/c3/internal/plugin/builtins/tts"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

// builtinPlugins lists the plugins compiled into the broker. Order matters
// for chain hooks (lower priority runs first); broker.RegisterBuiltinPlugins
// runs them in slice order.
var builtinPlugins = []broker.BuiltinPlugin{
	{Name: stt.Name, Register: func(h plugin.Host) error { return stt.Register(h) }},
	{Name: tts.Name, Register: func(h plugin.Host) error { return tts.Register(h) }},
}

type channelFactory func() channel.Channel

// registerConfiguredChannels constructs enabled transports in dependency order
// and isolates Start failures to the affected channel.
func registerConfiguredChannels(br *broker.Broker, mf *mappings.MappingsFile, telegramFactory, webFactory channelFactory) {
	type registration struct {
		name    string
		factory channelFactory
	}
	var registrations []registration
	if cc, ok := mf.Channels["telegram"]; ok && cc.BotToken != "" && cc.EnabledOrDefault() {
		registrations = append(registrations, registration{name: "telegram", factory: telegramFactory})
	} else {
		fmt.Fprintln(os.Stderr, "c3-broker: no enabled telegram bot_token in mappings.json — running without Telegram transport")
	}
	if cc, ok := mf.Channels["web"]; ok && cc.EnabledOrDefault() {
		if webFactory != nil {
			registrations = append(registrations, registration{name: "web", factory: webFactory})
		} else {
			log.Printf("c3-broker: web channel is configured but this build has no web transport")
		}
	}
	for _, registration := range registrations {
		if registration.factory == nil {
			continue
		}
		transport := registration.factory()
		if !registerChannel(br, registration.name, transport) {
			continue
		}
		if provider, ok := transport.(channel.BoardProvider); ok {
			registerChannel(br, channel.BoardChannelName, provider.BoardChannel())
		}
	}
	br.StartVoiceRecovery()
}

// registerChannel starts one transport; a failure is logged and leaves the
// others running.
func registerChannel(br *broker.Broker, name string, transport channel.Channel) bool {
	if err := br.RegisterChannel(transport); err != nil {
		log.Printf("c3-broker: channel %s failed to start: %v — continuing with other channels", name, err)
		fmt.Fprintf(os.Stderr, "c3-broker: channel %s failed to start: %v — continuing\n", name, err)
		return false
	}
	return true
}

// Exit codes follow BSD sysexits(3) where applicable so shell scripts can
// branch on the cause. Generic runtime failures still use 1 (EX_GENERIC).
const (
	exitOK      = 0  // success
	exitFailure = 1  // generic runtime error
	exitUsage   = 2  // unknown subcommand / malformed args
	exitDataErr = 65 // EX_DATAERR — mappings.json invalid
	exitNoInput = 66 // EX_NOINPUT — mappings.json missing/unreadable
	exitConfig  = 78 // EX_CONFIG — config-time failure (setup, install-codex-shim)
)

// hookCommands are the c3 plugin's hook subcommands (plugins/c3/hooks/hooks.json).
// Every one exits 0 on every path: a hook that fails can block a tool call or
// break the user's session.
var hookCommands = map[string]func(){
	// SessionStart. NEVER connects to the broker; runSessionHook returns nil
	// unconditionally.
	"session-hook": func() { _ = runSessionHook() },
	// Auto-mode approval and attachment reads. Silent on every failure,
	// including an unresolvable socket path or cache dir (no attachment check):
	// staying silent leaves Claude Code's own decision in place.
	"pretooluse-hook": func() {
		telegramDir, _ := channel.AttachmentCacheDir(telegram.Name)
		boardDir, _ := channel.AttachmentCacheDir(channel.BoardChannelName)
		uploadDir, _ := channel.AttachmentCacheDir(channel.UploadCacheName)
		runAutoHook(func(stdin io.Reader, stdout io.Writer, socketPath string) {
			autohook.RunPreToolUse(stdin, stdout, socketPath, telegramDir, boardDir, uploadDir)
		})
	},
	"agy-pretooluse-hook": func() {
		telegramDir, _ := channel.AttachmentCacheDir(telegram.Name)
		boardDir, _ := channel.AttachmentCacheDir(channel.BoardChannelName)
		uploadDir, _ := channel.AttachmentCacheDir(channel.UploadCacheName)
		socketPath, err := c3dir.SocketPath()
		if err != nil {
			_, _ = io.WriteString(os.Stdout, autohook.AgyPassThroughOutput)
			return
		}
		autohook.RunAgyPreToolUse(os.Stdin, os.Stdout, socketPath, telegramDir, boardDir, uploadDir)
	},
	"permission-denied-hook": func() { runAutoHook(autohook.RunPermissionDenied) },
	// What Claude Code in T3 asks for, on its way to the thread's card.
	"permission-request-hook": func() { runAutoHook(autohook.RunPermissionRequest) },
}

func runAutoHook(run func(stdin io.Reader, stdout io.Writer, socketPath string)) {
	if socketPath, err := c3dir.SocketPath(); err == nil {
		run(os.Stdin, os.Stdout, socketPath)
	}
}

func main() {
	if len(os.Args) >= 2 {
		if run, ok := hookCommands[os.Args[1]]; ok {
			run()
			return
		}
		switch os.Args[1] {
		case "inject":
			if err := runInject(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		case "test-serve":
			if err := runTestServe(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		case "setup":
			if err := runSetup(); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker setup: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "status":
			if err := runStatus(); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker status: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "topics":
			if err := runTopics(); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker topics: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "web":
			if err := runWeb(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker web: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "tts":
			if err := runTTS(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker tts: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "validate":
			if err := runValidate(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker validate: %v\n", err)
				// validate's job is exactly to test config integrity, so
				// surface EX_DATAERR (invalid contents) when we can't
				// even read/parse it.
				os.Exit(exitDataErr)
			}
			return
		case "install-codex-shim":
			if err := runInstallCodexShim(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker install-codex-shim: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "pair":
			if err := runPair(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker pair: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "guest":
			if err := runGuest(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker guest: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "t3":
			if err := runT3(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker t3: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "ping":
			if err := runPing(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker ping: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "sessions":
			if err := runSessions(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker sessions: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "install-claude-shim":
			if err := runInstallClaudeShim(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker install-claude-shim: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "uninstall-claude-shim":
			if err := runUninstallClaudeShim(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker uninstall-claude-shim: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "install-grok":
			if err := runInstallGrok(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker install-grok: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "install-agy":
			if err := runInstallAgy(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker install-agy: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "agy-resume":
			if err := runAgyResume(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker agy-resume: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "agy-title":
			if err := runAgyTitle(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker agy-title: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "install-cursor":
			if err := runInstallCursor(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker install-cursor: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "install-dcode":
			if err := runInstallDcode(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker install-dcode: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "install-desktop":
			if err := runInstallDesktop(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker install-desktop: %v\n", err)
				os.Exit(exitConfig)
			}
			return
		case "reload-config":
			if err := runReloadConfig(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker reload-config: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "service":
			if err := runService(os.Args[2:], os.Stdout); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker service: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "restart":
			if err := bounceUpgradeBroker(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(exitFailure)
			}
			return
		case "update":
			if err := runUpdate(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker update: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "refresh-hosts":
			if err := refreshHosts(); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker refresh-hosts: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "version", "--version", "-v":
			if err := runVersion(); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker version: %v\n", err)
				os.Exit(exitFailure)
			}
			return
		case "--help", "-h", "help":
			fmt.Print(usage)
			return
		default:
			if handleUnknownHookSubcommand(os.Args[1], os.Stdout) {
				return
			}
			fmt.Fprintf(os.Stderr, "c3-broker: unknown subcommand %q\n%s", os.Args[1], usage)
			os.Exit(exitUsage)
		}
	}

	if err := runDaemon(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-broker: %v\n", err)
		os.Exit(exitFailure)
	}
}

// handleUnknownHookSubcommand handles future *-hook subcommands that an older
// binary does not recognise yet: exiting non-zero from a PreToolUse hook blocks
// the tool call. Antigravity hooks treat empty stdout as an implicit deny, so
// unknown agy-*-hook subcommands emit AgyPassThroughOutput before exiting 0.
func handleUnknownHookSubcommand(arg string, stdout io.Writer) bool {
	if strings.HasPrefix(arg, "agy-") && strings.HasSuffix(arg, "-hook") {
		_, _ = io.WriteString(stdout, autohook.AgyPassThroughOutput)
		return true
	}
	return strings.HasSuffix(arg, "-hook")
}

const usage = `c3-broker — C3 daemon and operational tool.

Usage:
  c3-broker             Run as daemon (singleton-per-machine).
  c3-broker setup       Interactive config — gather bot token, DM chat id,
                        group chat id; validate against Telegram; write
                        ~/.config/c3/mappings.json (mode 0600).
  c3-broker status      Read-only health check (broker, socket, mappings,
                        channels, plugins, live claims).
  c3-broker reload-config
                        Send SIGHUP to the running broker so it re-reads
                        mappings.json without restarting sessions.
  c3-broker topics      List known topics + claim state (queries the
                        running broker via the unix socket).
  c3-broker web link|ca Mint a fresh web login link ("link") or send the web
                        private-CA certificate and SHA-256 fingerprint ("ca")
                        through the configured Telegram operator DM.
  c3-broker tts check|say <text>
                        Check TTS provider availability ("check"), or write
                        synthesized MP3 audio for <text> to stdout ("say").
  c3-broker validate [path]
                        Parse + validate mappings.json. Defaults to default
                        path. Exits 0 on valid, 65 on invalid.
  c3-broker install-codex-shim [--force]
                        Symlink the Go Codex launcher into ~/.local/bin and
                        Node-manager bin directories.
  c3-broker install-claude-shim [--force] [--path PATH]
                        Install a Claude Code wrapper at PATH (default
                        ~/.local/bin/claude) that auto-injects
                        --dangerously-load-development-channels=plugin:c3@c3
                        for interactive launches; subcommands pass through
                        untouched. Idempotent — preserves an existing flag.
  c3-broker uninstall-claude-shim [--force] [--path PATH]
                        Remove the installed Claude Code wrapper.
  c3-broker install-grok
                        Configure Grok Build for C3: enable leader mode,
                        pin mcp_servers.c3 → c3-grok-adapter, print plugin
                        install steps. Live Telegram inject requires leader.
  c3-broker install-cursor
                        Register the C3 adapter with Cursor Agent CLI: merge
                        mcpServers.c3 → c3-cursor-adapter into ~/.cursor/mcp.json.
                        Poll-only — Cursor has no idle-wake / channel push; use
                        fetch_queue for inbound. Do not use c3-claude-adapter
                        under Cursor (black-hole risk).
  c3-broker install-dcode
                        Register the C3 adapter with dcode (deepagents-code):
                        merge mcpServers.c3 → c3-dcode-adapter into
                        ~/.deepagents/.mcp.json. Live inbound when dcode runs
                        with DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1; otherwise
                        pull-only via fetch_queue.
  c3-broker install-desktop [--config|--path PATH]
                        Register the C3 adapter with Claude Desktop: merge an
                        mcpServers.c3 entry into claude_desktop_config.json at
                        the per-OS default path (or --config/--path PATH, e.g.
                        an MSIX install). Poll-only bridge; every other server
                        is kept.
  c3-broker pair [dm|group <chat_id> [--guests]]
                        Arm a pairing window on the running broker and print
                        the generated 4-digit code. Default target is "dm":
                        a new operator, so a known owner is asked on Telegram
                        first and the code shows on that card.
                        A group's code counts only from an operator: send it
                        as yourself, not as an anonymous admin. With --guests
                        the group's prompts and notices go to the owner's own
                        chat; for a group paired already the owner is asked.
  c3-broker guest add <name> | list | remove <name or chat_id>
                        People who may write to a session and nothing more.
                        "add" asks the owner on Telegram first.
  c3-broker t3 on|off|status
                        Connect chat topics to threads of T3 Code (Linux only).
                        "on" gives C3 a 30-day key to T3 and adds C3's tools to
                        T3's settings; "off" undoes both.
  c3-broker ping        Send a one-shot "this is me" reply to the Telegram
                        route the calling session currently holds, so the
                        human reading Telegram can identify which CLI tab
                        owns the topic. Matches caller PID first, falling
                        back to CWD.
  c3-broker sessions    List every live Claude Code / Codex session the
                        broker is currently tracking, with its CWD and
                        attached topic. Marks the calling session if it
                        can be matched via a parent-PID walk.
  c3-broker install-agy [--no-title|--revert-title]
                        Install or refresh the C3 Antigravity CLI plugin
                        (MCP config, hooks, rules, skills) and auto-configure
                        c3-broker agy-title when no title command is set.
  c3-broker agy-resume [--list|-l|--all --tmux|--mode auto|--force|--no-prompt|--dry-run] [topic]
                        Pick, list, or resume saved Antigravity CLI sessions
                        with automatic live-push arming once MCP is ready.
  c3-broker agy-title   Render a terminal tab title (working/idle indicator +
                        attached C3 topic name) from Antigravity CLI's native
                        title command JSON payload on stdin.
  c3-broker session-hook
                        Internal: the c3 plugin's SessionStart hook. Reads
                        the hook JSON on stdin, maps the ephemeral MCP
                        instance id to the stable --resume session id, and
                        writes a handoff the adapter reads to auto-attach a
                        resumed session. Never touches the broker socket;
                        always exits 0.
  c3-broker pretooluse-hook
                        Internal: the c3 plugin's PreToolUse hook. Allows a
                        tool call the broker holds an armed auto-mode
                        approval for (consuming it), and a Read of a Telegram,
                        board, or upload attachment download_attachment
                        returned to the same session, and in T3 Code C3's own
                        tools, except to send a file, to change the chat
                        or to write where the user didn't. Otherwise prints
                        nothing; always exits 0.
  c3-broker agy-pretooluse-hook
                        Internal: the Antigravity CLI PreToolUse hook. Auto-approves
                        read_file of session-downloaded attachments and exact
                        root-session c3-agy-adapter register, and relays scoped
                        escalated calls (BypassSandbox commands and reads,
                        writes, or edits outside workspace) to Telegram when
                        auto_mode_approval.enabled and
                        auto_mode_approval.agy_relay are both true. Always prints
                        a valid decision JSON and exits 0.
  c3-broker permission-denied-hook
                        Internal: the c3 plugin's PermissionDenied hook.
                        Reports an auto-mode denial so the broker can post an
                        Allow/Deny card, and prints retry:true only after an
                        operator's Allow is armed. Otherwise prints nothing;
                        always exits 0.
  c3-broker permission-request-hook
                        Internal: the c3 plugin's PermissionRequest hook. In
                        T3 Code, tells the broker what Claude Code asks
                        permission for. Never prints anything; always exits 0.
  c3-broker restart     Bounce the running broker with a controlled restart so
                        adapters reconnect and pick up an updated build.
  c3-broker update [--check]
                        Update C3 to the latest GitHub release: download the
                        platform tarball, verify it against SHA256SUMS, and
                        stage and replace the eleven core binaries in place (and
                        refresh a verified, already-installed C3 Codex launcher).
                        --check only reports current vs latest without
                        installing. A successful install runs refresh-hosts
                        and bounces the running broker.
  c3-broker service on|off|status
                        Start C3 together with the computer: a systemd user
                        unit on Linux, a launchd agent on macOS. (The service
                        itself starts "c3-broker service run".)
  c3-broker refresh-hosts
                        Internal: write C3's own files anew for the agents
                        that have them (Antigravity plugin, Codex rules,
                        Cursor commands, dcode skills). Run by an update.
  c3-broker version     Print this binary's build version ("dev" if unversioned).
  c3-broker --help      This text.
`

func runDaemon() (err error) {
	pidFile, err := c3dir.PidFilePath()
	if err != nil {
		return fmt.Errorf("resolve broker pid file: %w", err)
	}
	lock, err := c3dir.AcquireSingleton(pidFile)
	if err != nil {
		// Sibling broker already running; expected when an adapter races and
		// we lose. Exit silently.
		return nil
	}
	defer lock.Release()

	logFile, logPath := broker.SetupLogging()
	if logFile != nil {
		defer logFile.Close()
		fmt.Fprintf(os.Stderr, "c3-broker: log file %s\n", logPath)
	}

	// From here on, log any FATAL error to broker.log (SetupLogging wired the
	// stdlib logger above). An adapter-spawned broker's stderr is /dev/null, so
	// without this every boot-time death is invisible — no breadcrumb to debug,
	// which is exactly the silent-death class the recovery audit flagged.
	// Registered AFTER logFile.Close so (LIFO) it runs while the file is open.
	defer func() {
		if err != nil {
			log.Printf("c3-broker: FATAL: %v", err)
		}
	}()

	// v0.1.0-rc1's updater copied only binaries. A stable release broker carries
	// the runtime and repairs that legacy layout on its first restart. Failure is
	// loud but non-fatal: text routing must stay available when STT storage is
	// unwritable.
	if repaired, repairErr := ensureEmbeddedReleaseSTT(); repairErr != nil {
		log.Printf("c3-broker: WARNING embedded STT repair failed: %v", repairErr)
		fmt.Fprintf(os.Stderr, "c3-broker: WARNING embedded STT repair failed: %v\n", repairErr)
	} else if repaired {
		log.Printf("c3-broker: installed embedded STT runtime into the user-data fallback")
	}
	if repaired, repairErr := ensureEmbeddedReleaseTTS(); repairErr != nil {
		log.Printf("c3-broker: WARNING embedded TTS repair failed: %v", repairErr)
		fmt.Fprintf(os.Stderr, "c3-broker: WARNING embedded TTS repair failed: %v\n", repairErr)
	} else if repaired {
		log.Printf("c3-broker: installed embedded TTS runtime into the user-data fallback")
	}

	mfPath, err := mappings.DefaultPath()
	if err != nil {
		return fmt.Errorf("resolve mappings path: %w", err)
	}
	// Resilient load: ReadWithBak falls back to the last-good mappings.json.bak
	// if the primary is present but corrupt (a hand-edit typo), so a bad edit no
	// longer dead-ends boot. A MISSING primary still seeds a skeleton; a corrupt
	// primary with NO usable .bak fails loudly (we do NOT seed a skeleton over a
	// real-but-broken config — that could silently mis-route messages).
	mf, usedBak, rerr := mappings.ReadWithBak(mfPath)
	if rerr != nil {
		if os.IsNotExist(rerr) {
			mf = &mappings.MappingsFile{
				SchemaVersion: 1,
				Channels:      map[string]mappings.ChannelConfig{},
				Mappings:      map[string]mappings.Mapping{},
			}
			if mkErr := os.MkdirAll(filepath.Dir(mfPath), 0700); mkErr != nil {
				return fmt.Errorf("mkdir mappings parent: %w", mkErr)
			}
			if wErr := mappings.Write(mfPath, mf); wErr != nil {
				return fmt.Errorf("write skeleton mappings: %w", wErr)
			}
			log.Printf("c3-broker: wrote skeleton %s — run `c3-broker setup` to configure", mfPath)
			fmt.Fprintf(os.Stderr, "c3-broker: wrote skeleton %s — run `c3-broker setup` to configure\n", mfPath)
		} else {
			return fmt.Errorf("read mappings %s (present but invalid, no usable .bak): %w", mfPath, rerr)
		}
	} else if usedBak {
		log.Printf("c3-broker: WARNING %s was invalid; loaded %s.bak instead — re-run `c3-broker setup` or fix the file", mfPath, mfPath)
		fmt.Fprintf(os.Stderr, "c3-broker: WARNING %s was invalid; loaded %s.bak instead\n", mfPath, mfPath)
	}
	if err := mf.Validate(); err != nil {
		return fmt.Errorf("validate mappings: %w", err)
	}

	// Prune expired auto-attach-on-resume entries so session_attachments doesn't
	// grow unbounded. Best-effort: a write failure is non-fatal (the in-memory
	// pruned state is still used this run).
	if n := mf.PruneSessionAttachments(time.Now().UTC(), broker.SessionAttachmentTTL); n > 0 {
		log.Printf("c3-broker: pruned %d expired session attachment(s)", n)
		if wErr := mappings.Write(mfPath, mf); wErr != nil {
			log.Printf("c3-broker: WARNING failed to persist session-attachment prune: %v", wErr)
		}
	}

	// Bound the SessionStart-hook handoff dir (instance-id → stable-id files
	// written by `c3-broker session-hook`). Best-effort; a leftover handoff is
	// harmless (the adapter only reads its own instance id), but stale files
	// shouldn't accumulate. 24h is well past the seconds-scale read window.
	if n := sessionhandoff.PruneStale(24*time.Hour, time.Now()); n > 0 {
		log.Printf("c3-broker: pruned %d stale session-handoff entr(ies)", n)
	}

	br := broker.New(mf)

	// Register builtin plugins BEFORE listening or starting channels, so the
	// plugin pipeline is ready when first requests or messages arrive.
	if err := br.RegisterBuiltinPlugins(builtinPlugins); err != nil {
		br.Shutdown()
		return fmt.Errorf("register plugins: %w", err)
	}

	sigC := make(chan os.Signal, 1)
	signal.Notify(sigC, append([]os.Signal{syscall.SIGTERM, syscall.SIGINT}, osutil.ReloadSignals()...)...)
	intent := newRestartIntent()
	defer intent.stop()
	requestRestart := func() {
		intent.request(br.BeginControlledRestart, controlledRestartWatchdog, func() {
			log.Print(controlledRestartWatchdogText)
			os.Exit(exitOK)
		})
	}
	br.RestartRequested = requestRestart

	// Bind the socket before writing caps, health, or starting channels/voice
	// recovery so a losing sibling exits without touching the winner's files
	// or polling Telegram.
	sockPath, err := c3dir.SocketPath()
	if err != nil {
		br.Shutdown()
		return fmt.Errorf("resolve broker socket: %w", err)
	}
	srv, err := broker.Bind(sockPath, br)
	if err != nil {
		br.Shutdown()
		// Sibling broker already serving the socket — same silent exit as
		// flock collision. 2026-05-09: prevents the
		// two-brokers-overlapping-on-the-socket bug after a restart race.
		if errors.Is(err, broker.ErrSiblingListening) {
			fmt.Fprintf(os.Stderr, "c3-broker: %v — exiting silently\n", err)
			return nil
		}
		return fmt.Errorf("listen on socket: %w", err)
	}

	// Capability marker: tells `/c3:reload-config` we support SIGHUP-driven
	// config reload. Old brokers (pre-2026-05-15) lack this file and the
	// slash command refuses to fire — sending SIGHUP to a broker without
	// a handler terminates it (Go default) and indirectly kills the MCP
	// adapter via CC's recycle behavior. Rewritten on every startup;
	// removed at clean shutdown so a stale file from a crashed broker
	// doesn't falsely advertise capabilities for a future older broker.
	capsPath, err := c3dir.CapsFilePath()
	if err != nil {
		srv.Stop()
		br.Shutdown()
		return fmt.Errorf("resolve broker capabilities file: %w", err)
	}
	if err := os.WriteFile(capsPath, []byte("sighup-reload\npair-mode-start\n"), 0600); err != nil {
		log.Printf("warn: write caps file %s: %v", capsPath, err)
	}
	defer os.Remove(capsPath)

	// One-time startup write of the connectivity status file the Claude Code
	// status line reads. At boot lastHealth is empty ⇒ writes "{}", which
	// clears any stale file left by a prior crash without falsely asserting
	// up/down. Ambient-only (never via NotifyHealth — no spurious popup). Done
	// before channels start emitting so the empty boot snapshot can never race
	// a detection-driven write.
	br.WriteHealthFile()

	// Slow refresh ticker: re-write health.json every healthRefreshInterval
	// regardless of health edges, so written_unix stays current while the
	// broker is alive. A reader treats a stale written_unix (or a dead pid) as
	// broker-down — closing the silent-death gap where a crashed broker froze
	// health.json at its last "up" value (audit health-observability-2). The
	// goroutine exits on br.Shutdown() (ctx cancel), so it never leaks.
	br.StartHealthRefresh()

	// Ask reaper: periodically expire stale `ask` round-trips (untapped, or
	// multi-select toggled-but-never-Done) and best-effort clear their live
	// keyboards, so an ask can't leak or leave a tappable keyboard past the
	// adapter's answer timeout (FIX-1). Exits on br.Shutdown() (ctx cancel).
	br.StartAskReaper()
	br.StartUpdateChecker(requestRestart)

	registerConfiguredChannels(br, mf,
		func() channel.Channel { return telegram.New() },
		func() channel.Channel { return webchannel.New() },
	)
	br.StartWatches()
	srv.Serve()

	// Default-deny posture: if no users are allowlisted yet,
	// auto-arm DM pairing so the operator can register their account
	// without manually editing mappings.json. The code is logged to
	// broker.log and echoed on stderr so the human sees it on a fresh
	// install. No auto re-arm on TTL expiry — manual /c3:pair after that.
	if code := br.AutoStartDMPairingIfEmpty(); code != "" {
		fmt.Fprintf(os.Stderr,
			"c3-broker: PAIRING — send `%s` to your bot within %v to pair (DM)\n",
			code, broker.PairTTL)
	}
	fmt.Fprintf(os.Stderr, "c3-broker: listening on %s (pid %d)\n", sockPath, os.Getpid())
	br.RestartT3Adapter() // it connects to the socket

	reload := func(_ os.Signal) {
		// Config reload — re-read mappings.json from disk and swap
		// the in-memory pointer. The /c3:reload-config slash command
		// sends this. Replaces the old /c3:restart-broker bounce
		// (which killed the adapter as a side effect — see
		// 2026-05-14 RESUME notes).
		newMF, err := br.ReloadMappings(mfPath)
		if err != nil {
			log.Printf("SIGHUP: reload %s failed: %v — keeping existing config", mfPath, err)
			return
		}
		log.Printf("SIGHUP: reloaded mappings from %s (channels=%d, mappings=%d, plugins=%d)",
			mfPath, len(newMF.Channels), len(newMF.Mappings), len(newMF.Plugins))
	}
	// Both paths share one teardown; signal preemption never runs it twice.
	var teardownOnce sync.Once
	teardown := func() { teardownOnce.Do(func() { br.StopT3Adapter(); srv.Stop(); br.Shutdown() }) }
	for {
		sig := nextRestartEvent(sigC, intent.events, reload)
		if sig == nil {
			sig = awaitControlledShutdown(sigC, func() { br.DrainRequests(); teardown() }, func() { intent.stop(); br.AbandonControlledRestart() }, reload)
			if sig == nil {
				return nil
			}
		}
		intent.stop()
		br.AbandonControlledRestart()
		log.Printf("received signal=%v, shutting down", sig)
		break
	}

	// Graceful shutdown with a hard watchdog. srv.Stop() closes the listener AND
	// every live adapter connection (so the HandleConn read loops parked in a
	// blocking ReadFrame return); br.Shutdown() drains the worker pool and stops
	// channels. Both bound their own waits, but as a LAST-RESORT backstop we cap
	// the whole sequence: if it hasn't finished within shutdownWatchdog, force
	// exit(0).
	//
	// A forced exit is safe: the durable inbound queue stays, and the Telegram
	// offset watermark only advances past a durably-stored update, so an abrupt
	// exit re-delivers at most the in-flight tail on the next start (dedup bounds
	// it). Only a message of the web chat or a board that is accepted and not yet
	// stored is lost; Shutdown logs how many. A
	// bounded forced exit is therefore better than a wedged drain, which
	// keeps the singleton flock and strands auto-update (the freshly installed
	// binary cannot start while the old process holds the lock).
	if !runShutdown(teardown, shutdownWatchdog) {
		log.Printf("c3-broker: graceful shutdown did not complete within %s — forcing exit(0). What is in the durable queue stays, and Telegram sends the rest of its messages again; a line above says if messages of the web chat or boards were not stored yet.", shutdownWatchdog)
		os.Exit(exitOK)
	}
	return nil
}

// shutdownWatchdog is the hard ceiling on graceful shutdown. srv.Stop and
// br.Shutdown each bound their own waits well under this (5s conn drain + 8s
// worker drain); this only fires if something wedges past all of them. 15s
// leaves headroom over the inner budgets while still beating both any human's
// patience and the Telegram long-poll's ~55s reconnect window, so auto-update's
// respawn is never stranded behind a still-held singleton flock.
const shutdownWatchdog = 15 * time.Second

// runShutdown runs shutdown in a goroutine and reports whether it completed
// within timeout. Factored out of the signal path so the watchdog DECISION is
// unit-testable without a real os.Exit: a test passes a shutdown func that blocks
// forever and asserts runShutdown returns false. On a false return the caller
// (main) force-exits; the leaked goroutine dies with the process.
func runShutdown(shutdown func(), timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		shutdown()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}
