package broker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// Process ids that no running process has, so a session that hung up is gone.
const (
	oldOwnerPID = 99_999_001
	askerPID    = 99_999_002
	thirdPID    = 99_999_003
	theOwner    = 42 // of the bot, see multiMappings
)

// handOverBroker has board plan of the session board-session, which holds the
// topic c3 too and has hung up. The bot's messages have the id that tapBoardCard names.
func handOverBroker(t *testing.T) (*Broker, *fakeChannel, *fakeBoardChannel) {
	t.Helper()
	b, telegram, _, boards := newBoardBroker(t)
	telegram.replyReturnID = 900
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		config := mf.Channels["telegram"]
		config.Topics = append(config.Topics, mappings.Topic{ChatID: -100, TopicID: 282, Name: "side", Group: "main"})
		mf.Channels["telegram"] = config
	})
	peer, stub, hangUp := connectSession(t, b, oldOwnerPID, boardCWD, boardSession)
	mustAttach(t, peer, ipc.AttachReq{Name: "c3"})
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})
	hangUp()
	eventually(t, func() bool { return !stub.IsConnected() })
	return b, telegram, boards
}

// ask has a session ask for board plan and returns what its agent hears.
func ask(t *testing.T, peer *ipc.Conn) string {
	t.Helper()
	answer := attachVia(t, peer, ipc.AttachReq{Expr: "+board:plan"})
	if answer.OK || !strings.Contains(answer.Err, "belongs to another session") {
		t.Fatalf("asking for the board: %+v", answer)
	}
	return answer.Err
}

func cardsSent(telegram *fakeChannel) (cards []c3types.ReplyArgs) {
	for _, reply := range telegram.sendRepliesSnapshot() {
		if len(reply.Buttons) > 0 {
			cards = append(cards, reply)
		}
	}
	return cards
}

// tapBoardCard is tapCard for the last card, whatever was sent after it.
func tapBoardCard(t *testing.T, b *Broker, telegram *fakeChannel, button int, userID int64) string {
	t.Helper()
	cards, edits := cardsSent(telegram), len(telegram.editCallsSnapshot())
	card := cards[len(cards)-1]
	b.resolveOwnerCard(MakeRouteKey("telegram", card.ChatID, card.TopicID),
		&c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Actor: c3types.Sender{UserID: userID}, Data: card.Buttons[button][0].Data})
	if calls := telegram.editCallsSnapshot(); len(calls) > edits {
		return calls[len(calls)-1].Text
	}
	return ""
}

func planOwner(boards *fakeBoardChannel) string {
	board, _ := boards.BoardByName("plan")
	return board.Owner.CLI + " " + board.Owner.SessionID
}

func TestABoardMovesByTheOwnersTap(t *testing.T) {
	for _, tc := range []struct {
		name    string
		connect func(t *testing.T, b *Broker) *ipc.Conn
		family  string
		asker   string // on the card
	}{
		{"a T3 thread", func(t *testing.T, b *Broker) *ipc.Conn { return connectThreadIn(t, b, "asker", "/work") }, "t3#thread", "t3 thread asker"},
		{"another session", func(t *testing.T, b *Broker) *ipc.Conn {
			peer, _, _ := connectSession(t, b, os.Getpid(), "/work", "asker")
			return peer
		}, "claude", "claude session asker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, telegram, boards := handOverBroker(t)
			peer := tc.connect(t, b)
			mustAttach(t, peer, ipc.AttachReq{Name: "side"})
			if answer := ask(t, peer); !strings.Contains(answer, "asked the user") || !strings.Contains(answer, "attach it again once they tapped Allow") {
				t.Fatalf("the agent heard %q", answer)
			}
			if answer := ask(t, peer); !strings.Contains(answer, "asked the user already") {
				t.Fatalf("the second time the agent heard %q", answer)
			}
			cards := cardsSent(telegram)
			if len(cards) != 1 || cards[0].ChatID != theOwner || cards[0].TopicID != nil {
				t.Fatalf("cards: %+v", cards)
			}
			text := strings.ReplaceAll(cards[0].Text, "\u200b", "")
			for _, want := range []string{"board plan", `the ` + tc.asker + ` in "/work", which holds "side" in Telegram?`, `belongs to the claude session …-session in "/proj"`} {
				if !strings.Contains(text, want) {
					t.Errorf("the card lacks %q:\n%s", want, text)
				}
			}
			if strings.Contains(text, "Guests") {
				t.Errorf("no guest reads anything of it:\n%s", text)
			}
			if after := tapBoardCard(t, b, telegram, 0, 43); after != "" || planOwner(boards) != "claude "+boardSession {
				t.Fatalf("a tap by somebody else: %q, owner %s", after, planOwner(boards))
			}

			tapped := make(chan string)
			go func() { tapped <- tapBoardCard(t, b, telegram, 0, theOwner) }()
			if event := systemEvent(t, peer); event.Title != "Board handed over" || !strings.Contains(event.Message, "+board:plan") {
				t.Fatalf("the new owner heard %+v", event)
			}
			if after := <-tapped; !strings.HasSuffix(after, "Allowed. That session has it now.") {
				t.Fatalf("the card reads %q", after)
			}
			if sa, _ := b.Mappings().LookupSessionAttachment(tc.family, "asker"); len(sa.Routes) != 2 {
				t.Fatalf("the new owner's record: %+v", sa.Routes)
			}
			if got := recoverThread(t, peer, "asker"); routeNames(got.Routes) != "board:plan side" || got.Output.Name != "side" {
				t.Fatalf("it holds %q, output %+v", routeNames(got.Routes), got.Output)
			}
			if again := mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"}); !strings.Contains(again.Notice, "Rules:") {
				t.Fatalf("no rules: %+v", again)
			}

			// After a restart too: the board is the new owner's, and the old one has the rest.
			b = restartBoardBroker(t, b, false)
			old, stub, _ := connectSession(t, b, thirdPID, boardCWD, boardSession)
			if !sameRouteSet(stub.Routes(), []RouteKey{c3TopicKey}) {
				t.Fatalf("the old session came back with %v", stub.Routes())
			}
			if answer := ask(t, old); !strings.Contains(answer, "asked the user") {
				t.Fatalf("the old session can't ask for it: %q", answer)
			}
		})
	}
}

func TestABoardIsNotAskedFor(t *testing.T) {
	b, telegram, boards := handOverBroker(t)
	for _, tc := range []struct {
		name, sid, cwd string
		pid            int
		req            ipc.AttachReq
		want           string
	}{
		{"by a session without a stable id", "", "/work", askerPID, ipc.AttachReq{Expr: "+board:plan"}, "no stable id"},
		{"by an adapter that only connects again", "asker", "/work", askerPID + 10, ipc.AttachReq{Expr: "+board:plan", Replay: true}, "belongs to another session"},
	} {
		peer, _, _ := connectSession(t, b, tc.pid, tc.cwd, tc.sid)
		if answer := attachVia(t, peer, tc.req); answer.OK || !strings.Contains(answer.Err, tc.want) || len(cardsSent(telegram)) != 0 {
			t.Fatalf("%s: %+v, %d cards", tc.name, answer, len(cardsSent(telegram)))
		}
	}

	holder, _, _ := connectSession(t, b, oldOwnerPID, boardCWD, boardSession)
	mustAttach(t, holder, ipc.AttachReq{Expr: "+board:plan"})
	peer, _, _ := connectSession(t, b, thirdPID, "/work", "asker")
	for _, steal := range []bool{false, true} {
		answer := attachVia(t, peer, ipc.AttachReq{Expr: "+board:plan", Steal: steal})
		if answer.OK || !strings.Contains(answer.Err, "detach it there first") || len(cardsSent(telegram)) != 0 {
			t.Fatalf("held by a live session, steal=%v: %+v, %d cards", steal, answer, len(cardsSent(telegram)))
		}
	}
	if planOwner(boards) != "claude "+boardSession {
		t.Fatalf("the board went to %s", planOwner(boards))
	}
}

func TestTheTapLooksAgain(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, b *Broker, boards *fakeBoardChannel)
		want   string
	}{
		{"it was closed", func(t *testing.T, b *Broker, boards *fakeBoardChannel) {
			boards.markClosed("plan")
			if err := b.closeBoardRoute(1); err != nil {
				t.Fatal(err)
			}
		}, "closed"},
		{"its owner came back to it", func(t *testing.T, b *Broker, _ *fakeBoardChannel) {
			peer, _, _ := connectSession(t, b, oldOwnerPID, boardCWD, boardSession)
			mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})
		}, "holds it again"},
		{"it belongs to a third by now", func(t *testing.T, _ *Broker, boards *fakeBoardChannel) {
			if err := boards.HandOverBoard(1, sessionOwner, channel.BoardOwner{CLI: "claude", SessionID: "third", CWD: "/third"}); err != nil {
				t.Fatal(err)
			}
		}, "another owner"},
		{"guests read the asker's topic by now", func(_ *testing.T, b *Broker, _ *fakeBoardChannel) {
			b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(-100) })
		}, "guests also read that session in \"guest group "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, telegram, boards := handOverBroker(t)
			peer := connectThreadIn(t, b, "asker", "/work")
			mustAttach(t, peer, ipc.AttachReq{Name: "side"})
			ask(t, peer)
			tc.change(t, b, boards)
			owner := planOwner(boards)
			if after := tapBoardCard(t, b, telegram, 0, theOwner); !strings.Contains(after, "Allowed, but nothing changed: ") || !strings.Contains(after, tc.want) {
				t.Fatalf("the card reads %q", after)
			}
			if planOwner(boards) != owner {
				t.Fatalf("the board went from %s to %s", owner, planOwner(boards))
			}
			if got := recoverThread(t, peer, "asker"); routeNames(got.Routes) != "side" {
				t.Fatalf("the asker holds %q", routeNames(got.Routes))
			}
		})
	}
}

func TestTheCardSaysWhereGuestsRead(t *testing.T) {
	b, telegram, boards := handOverBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(-100) })
	peer := connectThreadIn(t, b, "asker", "/work")
	mustAttach(t, peer, ipc.AttachReq{Name: "side"})
	ask(t, peer)
	if text := cardsSent(telegram)[0].Text; !strings.Contains(text, `Guests read what that session answers in "guest group `) || !strings.Contains(text, `side".`) {
		t.Fatalf("the card: %s", text)
	}
	go func() { _, _ = peer.ReadFrame() }() // the notice
	if after := tapBoardCard(t, b, telegram, 0, theOwner); !strings.HasSuffix(after, "Allowed. That session has it now.") || planOwner(boards) != "t3#thread asker" {
		t.Fatalf("the card reads %q, owner %s", after, planOwner(boards))
	}
}

// A chat that the session can come back to counts, whatever C3 knows it from.
func TestGuestChatsOfASessionThatIsAway(t *testing.T) {
	b, _, _ := handOverBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(-100) })
	peer, stub, hangUp := connectSession(t, b, os.Getpid(), "/work", "away")
	mustAttach(t, peer, ipc.AttachReq{Name: "side"})
	record, _ := b.Mappings().LookupSessionAttachment("claude", "away")
	path, err := mappings.DefaultPath() // where an early record is written with its CLI
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	hangUp()
	eventually(t, func() bool { return !stub.IsConnected() })
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.TombstoneSessionAttachment("claude", "away")
		mf.SessionAttachments = map[string]mappings.SessionAttachment{"early": record} // from before records had a CLI
	})
	for _, id := range []string{"away", "early"} {
		if guests := b.guestChatsOf(channel.BoardOwner{CLI: "claude", SessionID: id, CWD: "/work"}); len(guests) != 1 {
			t.Errorf("%s: %v", id, guests)
		}
	}
}

// The same id in another folder is another session.
func TestAnotherFolderAsksForItself(t *testing.T) {
	b, _, _ := handOverBroker(t)
	first, _, _ := connectSession(t, b, askerPID, "/work", "asker")
	ask(t, first)
	second, _, _ := connectSession(t, b, thirdPID, "/other", "asker")
	if answer := ask(t, second); !strings.Contains(answer, "to give it to another session than this one") {
		t.Fatalf("the agent heard %q", answer)
	}
}

func TestABoardIsRefusedByNoAndCanBeAskedForAgainLater(t *testing.T) {
	b, telegram, boards := handOverBroker(t)
	peer, _, _ := connectSession(t, b, askerPID, "/work", "asker")
	ask(t, peer)
	b.ownerCards.mu.Lock()
	for _, card := range b.ownerCards.m {
		card.expireAt = time.Now().Add(time.Minute) // he answers late
	}
	b.ownerCards.mu.Unlock()
	if after := tapBoardCard(t, b, telegram, 1, theOwner); !strings.HasSuffix(after, "Not allowed") || planOwner(boards) != "claude "+boardSession {
		t.Fatalf("the card reads %q, owner %s", after, planOwner(boards))
	}
	if answer := ask(t, peer); !strings.Contains(answer, "said No. C3 asks them again 10 minutes after that No") || len(cardsSent(telegram)) != 1 {
		t.Fatalf("right after the No the agent heard %q, %d cards", answer, len(cardsSent(telegram)))
	}
	if tapBoardCard(t, b, telegram, 0, theOwner); planOwner(boards) != "claude "+boardSession {
		t.Fatalf("Allow after the No gave the board to %s", planOwner(boards))
	}
	b.ownerCards.mu.Lock()
	for _, card := range b.ownerCards.m {
		if left := time.Until(card.expireAt); left < PairTTL-time.Minute {
			t.Errorf("the No holds for %v from the tap", left)
		}
		card.expireAt = time.Now()
	}
	b.ownerCards.mu.Unlock()
	if ask(t, peer); len(cardsSent(telegram)) != 2 {
		t.Fatalf("%d cards after asking again later", len(cardsSent(telegram)))
	}
	b.ownerCards.mu.Lock()
	clear(b.ownerCards.m)
	b.ownerCards.mu.Unlock()

	b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		telegram.MasterUserID = 0
		mf.Channels["telegram"] = telegram
	})
	if answer := ask(t, peer); !strings.Contains(answer, "master_user_id") {
		t.Fatalf("without a known owner the agent heard %q", answer)
	}
}

func TestAnAskerThatIsGoneGetsTheBoardWhenItIsBack(t *testing.T) {
	b, telegram, boards := handOverBroker(t)
	peer, stub, hangUp := connectSession(t, b, askerPID, "/work", "asker")
	ask(t, peer)
	hangUp()
	eventually(t, func() bool { return !stub.IsConnected() })
	path, err := mappings.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	_, bystander, _ := connectSession(t, b, oldOwnerPID+10, "/work", "bystander")
	if after := tapBoardCard(t, b, telegram, 0, theOwner); !strings.Contains(after, "The session is not connected") || planOwner(boards) != "claude asker" {
		t.Fatalf("the card reads %q, owner %s", after, planOwner(boards))
	}
	if holder, isHeld := b.Routes.Holder(firstBoard); isHeld || bystander.HasRoute(firstBoard) {
		t.Fatalf("a session that asked for nothing got the board: %+v", holder)
	}
	saved, err := mappings.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if sa, _ := saved.LookupSessionAttachment("claude", boardSession); len(sa.Routes) != 1 {
		t.Fatalf("the old owner's saved record still has the board: %+v", sa.Routes)
	}
	peer, _, _ = connectSession(t, b, thirdPID, "/work", "asker")
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})
}

// A board has one holder, and that is its owner, whatever happens while it changes hands.
func TestNobodyClaimsABoardWhileItChangesHands(t *testing.T) {
	for _, tc := range []struct {
		name   string
		isDone bool // right after the change instead of before it
		meddle func(b *Broker, old *ipc.Conn, boards *fakeBoardChannel)
		holder string
	}{
		{"the old owner attaches", false, func(_ *Broker, old *ipc.Conn, _ *fakeBoardChannel) {
			_ = old.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:plan"})
		}, "asker"},
		{"the old session resumes", false, func(b *Broker, _ *ipc.Conn, _ *fakeBoardChannel) {
			for _, stub := range b.Stubs.Snapshot() {
				if stub.PID == oldOwnerPID && stub.IsConnected() {
					b.claimRecordedRoute(stub, boardSession, firstBoard, "board:plan")
				}
			}
		}, "asker"},
		{"the board is closed", true, func(b *Broker, _ *ipc.Conn, boards *fakeBoardChannel) {
			boards.markClosed("plan")
			_ = b.closeBoardRoute(1)
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, telegram, boards := handOverBroker(t)
			old, stub, _ := connectSession(t, b, oldOwnerPID, boardCWD, boardSession)
			if stub.HasRoute(firstBoard) { // it came back with all it had
				if err := old.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease, Target: "board:plan"}); err != nil {
					t.Fatal(err)
				}
				readOp(t, old, ipc.OpReleaseResult)
			}
			go func() { // reads what comes, so that no write waits for it
				for {
					if _, err := old.ReadFrame(); err != nil {
						return
					}
				}
			}()
			peer, asker, _ := connectSession(t, b, askerPID, "/work", "asker")
			ask(t, peer)
			go func() {
				for {
					if _, err := peer.ReadFrame(); err != nil {
						return
					}
				}
			}()
			meddled := make(chan struct{})
			boards.aroundHandOver = func(isDone bool) {
				if isDone == tc.isDone {
					go func() { defer close(meddled); tc.meddle(b, old, boards) }()
					time.Sleep(150 * time.Millisecond)
				}
			}
			tapBoardCard(t, b, telegram, 0, theOwner)
			<-meddled
			time.Sleep(50 * time.Millisecond)
			holder, isHeld := b.Routes.Holder(firstBoard)
			if tc.holder == "" && isHeld || tc.holder != "" && holder != asker {
				t.Fatalf("the board is held by %+v (%v), want %q", holder, isHeld, tc.holder)
			}
		})
	}
}

// A client that doesn't read its refusal must not hold up everybody else's board.
func TestAStuckClientHoldsUpNoOtherBoard(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	holder, _, _ := connectSession(t, b, oldOwnerPID, boardCWD, boardSession)
	mustAttach(t, holder, ipc.AttachReq{Expr: "+board:plan"})
	stuck, _, _ := connectSession(t, b, thirdPID, boardCWD, boardSession) // the same session, opened twice
	if err := stuck.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:plan"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond) // it is refused, and nobody reads that
	other, _, _ := connectSession(t, b, askerPID, "/work", "asker")
	mustAttach(t, other, ipc.AttachReq{Expr: "+board:notes"})
	var refused ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, stuck, ipc.OpAttached), &refused); err != nil || refused.OK || refused.Proposal == nil || refused.Proposal.Action != "force_steal" {
		t.Fatalf("the refusal, once read: %+v, %v", refused, err)
	}
}

// One process can go from session to session, so its number and folder don't make two of them one.
func TestALiveSessionKeepsItsBoardFromAnotherOneOfItsProcess(t *testing.T) {
	b, telegram, boards := handOverBroker(t)
	asker, _, _ := connectSession(t, b, oldOwnerPID, boardCWD, "asker")
	ask(t, asker)
	owner, _, _ := connectSession(t, b, oldOwnerPID, boardCWD, boardSession)
	mustAttach(t, owner, ipc.AttachReq{Expr: "+board:plan"})
	if after := tapBoardCard(t, b, telegram, 0, theOwner); !strings.Contains(after, `the claude session …-session in "/`) || !strings.Contains(after, "holds it again") {
		t.Fatalf("the card reads %q", after)
	}
	if answer := ask(t, asker); !strings.Contains(answer, "detach it there first") || len(cardsSent(telegram)) != 1 {
		t.Fatalf("the agent heard %q, %d cards", answer, len(cardsSent(telegram)))
	}
	if holder, _ := b.Routes.Holder(firstBoard); planOwner(boards) != "claude "+boardSession || holder == nil || holder.StableSessionIDValue() != boardSession {
		t.Fatalf("the board went to %s, held by %+v", planOwner(boards), holder)
	}
}

func TestTheCardKnowsAllTheGuestsOfASession(t *testing.T) {
	const warning = `Guests read what that session answers in "guest group `
	sideRef := mappings.RouteRef{Channel: "telegram", ChatID: -100, TopicID: ptrI64Val(282), Name: "side", Group: "main"}
	record := func(b *Broker) {
		b.mutateMappings(func(mf *mappings.MappingsFile) {
			mf.UpsertSessionAttachment("claude", "asker", mappings.SessionAttachment{Channel: sideRef.Channel, ChatID: sideRef.ChatID, TopicID: sideRef.TopicID,
				Name: "side", LastAttachedAt: time.Now().UTC(), Routes: []mappings.RouteRef{sideRef}, Output: &sideRef})
		})
	}
	openToGuests := func(b *Broker) {
		b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(-100) })
	}
	otherConnection := func(t *testing.T, b *Broker) {
		peer, _, _ := connectSession(t, b, thirdPID, "/work", "asker")
		mustAttach(t, peer, ipc.AttachReq{Name: "side"})
		b.mutateMappings(func(mf *mappings.MappingsFile) { delete(mf.SessionAttachmentsByCLI["claude"], "asker") })
	}
	for name, hold := range map[string]func(t *testing.T, b *Broker){
		"in its record":               func(_ *testing.T, b *Broker) { record(b) },
		"on another connection of it": otherConnection,
	} {
		t.Run(name, func(t *testing.T) {
			b, telegram, _ := handOverBroker(t)
			openToGuests(b)
			peer, _, _ := connectSession(t, b, askerPID, "/work", "asker")
			hold(t, b)
			ask(t, peer)
			if text := cardsSent(telegram)[0].Text; !strings.Contains(text, warning) {
				t.Fatalf("the card: %s", text)
			}
		})
		t.Run(name+" since the card", func(t *testing.T) {
			b, telegram, boards := handOverBroker(t)
			openToGuests(b)
			peer, _, _ := connectSession(t, b, askerPID, "/work", "asker")
			ask(t, peer)
			if text := cardsSent(telegram)[0].Text; strings.Contains(text, "Guests") {
				t.Fatalf("the card: %s", text)
			}
			hold(t, b)
			if after := tapBoardCard(t, b, telegram, 0, theOwner); !strings.Contains(after, "guests also read that session in ") || planOwner(boards) != "claude "+boardSession {
				t.Fatalf("the card reads %q, owner %s", after, planOwner(boards))
			}
		})
	}
}

func TestACardIsForOneOfTwoSessionsInAFolder(t *testing.T) {
	b, telegram, _ := handOverBroker(t)
	first, _, _ := connectSession(t, b, askerPID, "/work", "7f3a-11111111")
	second, _, _ := connectSession(t, b, thirdPID, "/work", "7f3a-22222222")
	ask(t, first)
	if text := cardsSent(telegram)[0].Text; !strings.Contains(text, "Give board plan to the claude session …11111111 in ") {
		t.Fatalf("the card: %s", text)
	}
	if answer := ask(t, second); !strings.Contains(answer, "to another session than this one") || len(cardsSent(telegram)) != 1 {
		t.Fatalf("the second session heard %q, %d cards", answer, len(cardsSent(telegram)))
	}
	if answer := ask(t, first); !strings.Contains(answer, "to give it to this one") {
		t.Fatalf("the first session heard %q", answer)
	}
}

func TestNamesOnTheCardAreCleanAndShort(t *testing.T) {
	x := func(count int) string { return strings.Repeat("x", count) }
	for _, tc := range []struct {
		owner channel.BoardOwner
		want  string
	}{
		{channel.BoardOwner{CLI: x(40), SessionID: "one", CWD: "w"}, "the " + x(30) + `… session one in "w"`},
		{channel.BoardOwner{CLI: x(40) + "#thread", SessionID: "one", CWD: "w"}, "the " + x(30) + `… thread one in "w"`},
		{channel.BoardOwner{CLI: "cla\u202eude\u200b", SessionID: "o\u2066n\ne", CWD: "w\u202e\u3164w"}, `the claude session on e in "ww"`},
		{channel.BoardOwner{CLI: "claude", SessionID: "one", CWD: x(400)}, `the claude session one in "` + x(300) + `…"`},
	} {
		if got := boardOwnerText(tc.owner); got != tc.want {
			t.Errorf("%+v reads\n%s, want\n%s", tc.owner, got, tc.want)
		}
	}

	b, telegram, _ := handOverBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		config := mf.Channels["telegram"]
		config.Topics = append(config.Topics, mappings.Topic{ChatID: -100, TopicID: 283, Name: `a" in Telegram?` + "\u202e" + x(100), Group: "main"})
		mf.Channels["telegram"] = config
	})
	peer, _, _ := connectSession(t, b, askerPID, "/work", "asker")
	mustAttach(t, peer, ipc.AttachReq{TopicID: ptrI64Val(283), ChatID: -100})
	ask(t, peer)
	if text := cardsSent(telegram)[0].Text; !strings.Contains(text, `, which holds "a∖" in Telegram?`+x(45)+`…" in Telegram?`+"\n") {
		t.Fatalf("the card: %s", text)
	}
}

func TestTheConnectionThatAskedGetsTheBoard(t *testing.T) {
	b, telegram, _ := handOverBroker(t)
	peer, asker, _ := connectSession(t, b, askerPID, "/work", "asker")
	for i := range 12 {
		connectSession(t, b, thirdPID+10+i, "/work", "asker")
	}
	ask(t, peer)
	tapBoardCard(t, b, telegram, 0, theOwner)
	if holder, _ := b.Routes.Holder(firstBoard); holder != asker {
		t.Fatalf("the board is held by %+v", holder)
	}
}

// A resume names the record's output, which can't be a board that is gone.
func TestTheOldOwnersRecordGetsAnotherOutput(t *testing.T) {
	b, _, _, boards := newBoardBroker(t)
	boards.mustCreate(t, "plan", sessionOwner)
	seedRestartRecord(b, restartPlanRef, restartWebRef, restartTopicRef, restartPlanRef)
	if err := boards.HandOverBoard(1, sessionOwner, channel.BoardOwner{CLI: "claude", SessionID: "asker", CWD: "/work"}); err != nil {
		t.Fatal(err)
	}
	if !b.dropBoardFromIdleRecord(sessionOwner, firstBoard) || recordedOutput(t, b) != c3TopicKey {
		t.Fatalf("the record's output is %s", routeKeyStr(recordedOutput(t, b)))
	}
	if _, done, resp := recoverViaPeer(t, b, boardCWD, boardSession); !resp.Recovered || resp.Name != "c3" || resp.Output == nil || resp.Output.Name != "c3" {
		t.Errorf("the old owner came back to %+v", resp)
	} else {
		done()
	}
}
