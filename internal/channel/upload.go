package channel

import (
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
)

// UploadCacheName names the attachment cache (AttachmentCacheDir) that fetched
// uploads are moved to.
const UploadCacheName = "upload"

// UploadRoute is the route an upload link belongs to: its files go to whoever
// holds that route, or wait in its queue.
type UploadRoute struct {
	Channel string `json:"channel"`
	ChatID  int64  `json:"chat_id"`
	TopicID *int64 `json:"topic_id,omitempty"`
}

// UploadLink is one link to the upload page. It expires at Expires unless it is
// used before then, which moves it on.
type UploadLink struct {
	URL     string
	Expires time.Time
}

// UploadedFile is one file for the session, fetched by ID.
type UploadedFile struct {
	ID   string
	Name string
	Size int64
}

// UploadDelivery is one finished selection of files on its way to a session.
// MessageID is 0 until it was announced on its route.
type UploadDelivery struct {
	ID        string
	Route     UploadRoute
	Sender    c3types.Sender // the signed-in viewer who sent the files
	Files     []UploadedFile
	Received  int // files that arrived; more than len(Files) when they were packed into one zip
	Missing   int // files of the selection that did not arrive
	MessageID int64
}

// UploadKeeper is implemented by the channel that serves upload links (web) and
// called by the broker, which announces and queues what was received.
type UploadKeeper interface {
	CreateUploadLink(route UploadRoute) (UploadLink, error)
	// SweepUploads does the time-based work and returns the selections still to
	// be delivered, and the delivered ones holding files nobody fetched in time.
	SweepUploads() (deliveries, unfetched []UploadDelivery)
	// AnnounceUpload records that sentID announced the selection on its route and
	// returns the message id its inbound must carry. On the web chat's own route
	// sentID is 0: the channel shows text as the owner's own message.
	AnnounceUpload(id string, sentID int64, text string) (messageID int64, err error)
	// FinishUpload records that the selection's inbound is stored.
	FinishUpload(id string) error
	// DropUpload removes the files of a selection nobody will fetch.
	DropUpload(id string) error
	// FetchUpload returns the local path of an uploaded file.
	FetchUpload(fileID string) (path string, err error)
}

// UploadHost is the host extension the upload keeper calls on the broker.
type UploadHost interface {
	// UploadsReady says a selection is ready to deliver. It does not block.
	UploadsReady()
}
