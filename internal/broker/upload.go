package broker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// Files sent through upload links. The web channel receives and keeps them; the
// broker hands out the links, announces what came on the link's route, and puts
// it in that route's queue like any other message.

const uploadSweepInterval = time.Minute

var uploadFileID = regexp.MustCompile(`^up-[0-9a-f]{32}$`)

func (b *Broker) uploadKeeper() (channel.UploadKeeper, error) {
	web, err := b.Channel("web")
	if err != nil {
		return nil, errors.New("upload links need C3's web channel, which is not running here")
	}
	keeper, ok := web.(channel.UploadKeeper)
	if !ok {
		return nil, errors.New("this C3's web channel has no upload links")
	}
	return keeper, nil
}

// createUploadLink answers the upload_link tool for one held route.
func (b *Broker) createUploadLink(route RouteKey, args map[string]any) (map[string]any, error) {
	if err := rejectDestinationOverride(route, args); err != nil {
		return nil, err
	}
	if isBoardRoute(route) {
		return nil, errors.New("upload_link: a board has no upload link; pass channel=<your Telegram topic or web>, or let the owner attach the file in the board's chat")
	}
	keeper, err := b.uploadKeeper()
	if err != nil {
		return nil, fmt.Errorf("upload_link: %w", err)
	}
	link, err := keeper.CreateUploadLink(channel.UploadRoute{Channel: route.Channel, ChatID: route.ChatID, TopicID: routeTopicID(route)})
	if err != nil {
		return nil, fmt.Errorf("upload_link: %w", err)
	}
	text := fmt.Sprintf("%s\nSend this link to the user. It takes many files or a whole folder, of any size C3's limits allow, and works until %s (each use extends it by a day). "+
		"What they send comes to %s as a message with file ids for download_attachment.", link.URL, link.Expires.Format("2 Jan 15:04"), b.routeLabel(route))
	if route.Channel == "telegram" {
		text += " Tell them: long-press the link and choose Open in browser, because Telegram's own browser is not signed in to C3."
	}
	if address, err := url.Parse(link.URL); err == nil && isLoopbackName(address.Hostname()) {
		text += " WARNING: this link opens only on the computer C3 runs on. A phone needs channels.web.public_url or a front (docs/WEB.md)."
	}
	return mcpText(text), nil
}

func isLoopbackName(host string) bool {
	return host == "localhost" || strings.HasPrefix(host, "127.") || host == "::1"
}

// fetchUpload answers download_attachment for an uploaded file. It needs no
// route: the id is the file's own and unguessable, and a /drain may have moved
// its message to another session.
func (b *Broker) fetchUpload(fileID string) (map[string]any, error) {
	keeper, err := b.uploadKeeper()
	if err != nil {
		return nil, fmt.Errorf("download_attachment: %w", err)
	}
	path, err := keeper.FetchUpload(fileID)
	if err != nil {
		return nil, fmt.Errorf("download_attachment: %w", err)
	}
	return mcpText(path), nil
}

var _ channel.UploadHost = (*BrokerHost)(nil)

// UploadsReady wakes deliverUploads.
func (h *BrokerHost) UploadsReady() {
	select {
	case h.broker.uploadWake <- struct{}{}:
	default: // a sweep is due already
	}
}

// deliverUploads runs until the broker stops: now, every minute, and whenever
// the web channel says a selection is complete. One goroutine, so no selection is
// delivered twice at once; and it isn't the web channel's, whose Stop must not
// wait for a send.
func (b *Broker) deliverUploads(keeper channel.UploadKeeper) {
	ticker := time.NewTicker(uploadSweepInterval)
	defer ticker.Stop()
	for {
		b.sweepUploads(keeper)
		select {
		case <-ticker.C:
		case <-b.uploadWake:
		case <-b.ctx.Done():
			return
		}
	}
}

func (b *Broker) sweepUploads(keeper channel.UploadKeeper) {
	defer recoverGoroutine("sweepUploads")
	deliveries, unfetched := keeper.SweepUploads()
	for _, delivery := range deliveries {
		if err := b.deliverUpload(keeper, delivery); err != nil {
			log.Printf("upload %s for %s: not delivered yet: %v", delivery.ID, routeKeyStr(uploadRouteKey(delivery)), err)
		}
	}
	for _, delivery := range unfetched {
		text := fmt.Sprintf("🗑 %s sent through an upload link and never opened by a session, removed after two weeks: %s.", uploadCount(len(delivery.Files)), uploadNames(delivery.Files))
		_, err := b.sendUploadNotice(delivery, text)
		if err == nil {
			err = keeper.DropUpload(delivery.ID)
		}
		if err != nil {
			log.Printf("upload %s: unfetched files kept, the notice failed: %v", delivery.ID, err)
		}
	}
}

func uploadRouteKey(delivery channel.UploadDelivery) RouteKey {
	return MakeRouteKey(delivery.Route.Channel, delivery.Route.ChatID, delivery.Route.TopicID)
}

func (b *Broker) sendUploadNotice(delivery channel.UploadDelivery, text string) (int64, error) {
	ch, err := b.Channel(delivery.Route.Channel)
	if err != nil {
		return 0, err
	}
	return ch.SendReply(c3types.ReplyArgs{Channel: delivery.Route.Channel, ChatID: delivery.Route.ChatID, TopicID: delivery.Route.TopicID, Text: text})
}

// deliverUpload announces a selection on its route once, then puts it in the
// route's queue. Each step is recorded, so a restart in between carries on.
func (b *Broker) deliverUpload(keeper channel.UploadKeeper, delivery channel.UploadDelivery) error {
	if len(delivery.Files) == 0 { // the session fetched them all, and C3 stopped before it could note that
		return keeper.FinishUpload(delivery.ID)
	}
	inbound := uploadInbound(delivery)
	if b.Gate(inbound) != GateAllow {
		log.Printf("upload %s for %s: the route no longer admits its sender; files removed", delivery.ID, routeKeyStr(uploadRouteKey(delivery)))
		return keeper.DropUpload(delivery.ID)
	}
	if delivery.MessageID == 0 {
		text := uploadAnnouncement(delivery)
		var sentID int64
		var err error
		if delivery.Route.Channel != "web" { // there a reply would be the agent's, and be read aloud
			if sentID, err = b.sendUploadNotice(delivery, text); err != nil {
				return fmt.Errorf("announce: %w", err)
			}
		}
		if inbound.MessageID, err = keeper.AnnounceUpload(delivery.ID, sentID, text); err != nil {
			return err
		}
	}
	resultCh := make(chan error, 1)
	if !b.Workers.SubmitWait(uploadRouteKey(delivery), Job{Kind: JobUpload, Upload: &UploadJob{Inbound: inbound, ResultCh: resultCh}}) {
		return errors.New("the route's worker is full or stopped")
	}
	select { // no timeout: a stopped worker answers too
	case err := <-resultCh:
		if err != nil {
			return err
		}
	case <-b.ctx.Done():
		return b.ctx.Err()
	}
	return keeper.FinishUpload(delivery.ID)
}

func uploadCount(count int) string {
	if count == 1 {
		return "1 file"
	}
	return fmt.Sprintf("%d files", count)
}

func uploadNames(files []channel.UploadedFile) string {
	names := make([]string, 0, len(files))
	for _, file := range files {
		names = append(names, file.Name)
	}
	return strings.Join(names, ", ")
}

func uploadSize(bytes int64) string {
	if bytes >= 1<<30 {
		return fmt.Sprintf("%.1f GB", float64(bytes)/(1<<30))
	}
	if bytes < 1<<20 {
		return fmt.Sprintf("%d KB", (bytes+1023)>>10)
	}
	return mbString(bytes)
}

// uploadAnnouncement is what the route's people read; on the web chat it is the
// owner's own message.
func uploadAnnouncement(delivery channel.UploadDelivery) string {
	var total int64
	for _, file := range delivery.Files {
		total += file.Size
	}
	text, end := fmt.Sprintf("📎 Received %s (%s)", uploadCount(delivery.Received), uploadSize(total)), "."
	if delivery.Route.Channel == "web" {
		text, end = fmt.Sprintf("📎 %s (%s): %s", uploadCount(delivery.Received), uploadSize(total), uploadNames(delivery.Files)), ""
		if delivery.Received == 1 {
			text = fmt.Sprintf("📎 %s (%s)", delivery.Files[0].Name, uploadSize(total))
		}
	}
	if delivery.Missing > 0 {
		end = fmt.Sprintf(". %s didn't arrive; choose the same again on the upload page and it carries on.", uploadCount(delivery.Missing))
	}
	return text + end
}

// uploadInbound is the session's message. Names are listed in the text too: most
// adapters show an attachment as its kind and id only.
func uploadInbound(delivery channel.UploadDelivery) *c3types.Inbound {
	inbound := &c3types.Inbound{
		Channel: delivery.Route.Channel, ChatID: delivery.Route.ChatID, TopicID: delivery.Route.TopicID,
		MessageID: delivery.MessageID, Sender: delivery.Sender, Timestamp: time.Now(),
		ConvKind: c3types.ConvKindDM, Kind: c3types.InboundMessage, V: c3types.InboundRecordVersion,
	}
	if delivery.Route.ChatID < 0 {
		inbound.ConvKind = c3types.ConvKindGroup
	}
	var text strings.Builder
	fmt.Fprintf(&text, "Uploaded: %s", uploadCount(delivery.Received))
	if delivery.Received > len(delivery.Files) {
		text.WriteString(" in one zip")
	}
	text.WriteString(". Fetch with download_attachment:")
	for _, file := range delivery.Files {
		fmt.Fprintf(&text, "\n- %s (%s): %s", file.Name, uploadSize(file.Size), file.ID)
		inbound.Attachments = append(inbound.Attachments, c3types.Attachment{Kind: "document", FileID: file.ID, Name: file.Name, Size: file.Size})
	}
	if delivery.Missing > 0 {
		fmt.Fprintf(&text, "\n%s of the selection did not arrive.", uploadCount(delivery.Missing))
	}
	inbound.Text = text.String()
	return inbound
}

// UploadJob asks the route's worker to store one selection's inbound and answers
// nil only when its row is stored. No channel would send it again, unlike other
// inbounds.
type UploadJob struct {
	Inbound  *c3types.Inbound
	ResultCh chan<- error
}

func (job *UploadJob) answer(err error) {
	select {
	case job.ResultCh <- err:
	default:
	}
}

func (w *RouteWorker) handleUpload(ctx context.Context, job *UploadJob) {
	defer recoverGoroutineThen("worker.handleUpload", func() { job.answer(errors.New("internal panic")) })
	if w.broker == nil || w.broker.Queue == nil {
		job.answer(errors.New("the durable queue is off; delivery waits for a restart with it on"))
		return
	}
	// Stored before, by an answer that was lost: still pending, or already read.
	isStored, err := w.isUploadPending(job.Inbound)
	if err == nil && !isStored && !w.dedup.alreadySeen(job.Inbound.MessageID) {
		w.flushOccurrences(ctx, []inboundOccurrence{occurrence(job.Inbound, nil)})
		if isStored, err = w.isUploadPending(job.Inbound); err == nil && !isStored {
			err = errors.New("the queue did not take it")
		}
	}
	job.answer(err)
}

func (w *RouteWorker) isUploadPending(inbound *c3types.Inbound) (bool, error) {
	pending, err := w.broker.Queue.PeekTracked(queueRouteKey(w.key), -1)
	if err != nil {
		return false, err
	}
	for i := range pending {
		for _, attachment := range pending[i].Inbound.Attachments {
			if attachment.FileID == inbound.Attachments[0].FileID {
				return true, nil
			}
		}
	}
	return false, nil
}
