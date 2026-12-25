package broker

import (
	"encoding/json"
	"log"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/t3"
)

const t3NewsLife = 24 * time.Hour // of the button

func (b *Broker) switchT3News(isOn bool) {
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.T3.TellOfOthers = isOn })
	if err := b.SaveMappings(); err != nil {
		log.Printf("/t3: news of other threads (%v) not saved: %v", isOn, err)
	}
}

// tellT3News tells the owner, in their private chat, what happened in a thread that has no chat. The adapter sends it
// again until it is told that this was done. What comes while the owner doesn't want to hear of it is done too.
func (b *Broker) tellT3News(conn *ipc.Conn, raw []byte) {
	defer recoverGoroutine("broker.tellT3News")
	var news ipc.T3News
	if json.Unmarshal(raw, &news) != nil {
		return
	}
	owner, isKnown := b.ownerChat()
	if isKnown && b.Mappings().T3.TellOfOthers && t3.IsOn() {
		if err := b.postT3News(owner, news.Thread); err != nil {
			log.Printf("/t3: news of a thread not sent: %v", err)
			return
		}
	}
	_ = conn.WriteJSON(ipc.T3NewsTaken{Op: ipc.OpT3NewsTaken, ID: news.ID})
}

func (b *Broker) postT3News(owner RouteKey, thread ipc.T3Thread) error {
	text := stateSign(thread.State, thread.NeedsUser) + t3ThreadName(thread) + " · " + thread.State
	card := &t3Card{target: owner, chat: owner, threads: []ipc.T3Thread{thread}, isNews: true, expireAt: time.Now().Add(t3NewsLife)}
	canConnect := b.t3Attach(owner) != nil
	if holder, name := b.t3Holder(owner); canConnect && holder != "" {
		card.holder = holder
		text += "\n\n" + name + " has this chat now, and loses it if you connect the thread."
	}
	card.news = text
	return b.showT3Card(card, func(id string) (string, [][]c3types.Button) {
		if !canConnect {
			return text, nil
		}
		return card.view(id, "", time.Now())
	})
}
