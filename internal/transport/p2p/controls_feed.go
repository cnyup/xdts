package p2p

import (
	"context"
	"sync"
	"time"

	"xdts.io/mysql/internal/transport/internal/subscription"
	metav1 "xdts.io/mysql/proto/meta/v1"
	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// controlSignals wakes the readers of a control journal when a record is appended to it. A reader
// takes the channel of its pipeline before it looks at the journal, so an append that the look
// missed still wakes it; the channel is closed by the next append and made again on demand.
type controlSignals struct {
	lock     sync.Mutex
	channels map[string]chan struct{}
}

// channel returns the channel that the next append to the journal of pipeline closes.
func (s *controlSignals) channel(pipeline string) <-chan struct{} {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.channels == nil {
		s.channels = map[string]chan struct{}{}
	}
	signal := s.channels[pipeline]
	if signal == nil {
		signal = make(chan struct{})
		s.channels[pipeline] = signal
	}
	return signal
}

// notify says that the journal of pipeline has a record that was not there before. It is called
// once the record is committed, never before.
func (s *controlSignals) notify(pipeline string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if signal := s.channels[pipeline]; signal != nil {
		close(signal)
		delete(s.channels, pipeline)
	}
}

// serveControlsStream is the authority side of the push of one control journal. The reader opens
// the stream with its cursor and acknowledges what it applied; the feed runs the same action that
// a poll ran, whenever a record is appended, whenever the reader acknowledges, and at an interval
// that renews the registration of the reader and looks at the journal again.
func (b *Bus) serveControlsStream(stream transportv1alpha1.Peer_ControlsServer, certificate string) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(b.ctx, cancel)
	defer stop()
	frames := make(chan *transportv1alpha1.ControlsFrame, 1)
	go func() {
		defer close(frames)
		for {
			frame, err := stream.Recv()
			if err != nil {
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	refuse := func(err error) error { return stream.Send(&transportv1alpha1.ControlsPage{Error: errorCode(err)}) }
	var open *transportv1alpha1.ControlsOpen
	select {
	case frame, ok := <-frames:
		if !ok {
			return nil
		}
		open = frame.GetOpen()
	case <-time.After(b.config.PublishTimeout):
		return refuse(errInvalid)
	case <-ctx.Done():
		return nil
	}
	pipeline := open.GetPipeline()
	if open == nil || open.GetPeer() == nil || !metav1.ValidID(pipeline) {
		return refuse(errInvalid)
	}
	identity := identityFromWire(open.GetPeer())
	if b.network == nil || !b.network.initialized() {
		return refuse(errForbidden)
	}
	view, ok := b.network.peer(identity.ID)
	if !ok || view.Certificate != certificate || view.Endpoint != identity.Endpoint {
		return refuse(errForbidden)
	}
	acked, known := open.GetCursor(), open.GetKnown()
	sent := uint64(0)
	if known {
		sent = acked
	}
	ticker := time.NewTicker(controlsFeedInterval)
	defer ticker.Stop()
	acknowledge := func(frame *transportv1alpha1.ControlsFrame) error {
		ack := frame.GetAck()
		if ack == nil {
			return errInvalid
		}
		if !known || ack.GetCursor() > acked {
			acked, known = ack.GetCursor(), true
		}
		return nil
	}
	for {
		signal := b.controlSignals.channel(pipeline)
		began := time.Now()
		if err := b.checkPeer(stream.Context()); err != nil {
			return refuse(errForbidden)
		}
		request := coordinateRequest{Action: "controls", Session: identity.Session, Name: pipeline}
		if known {
			request.Cursors = map[string]uint64{pipeline: acked}
		}
		response, err := b.executePeer(ctx, view.Principal, identity, request, certificate)
		if err != nil {
			return refuse(err)
		}
		// The action returns what lies after the acknowledged cursor, which includes what was
		// pushed and is not acknowledged yet; only what was not pushed is sent.
		var fresh []controlRecord
		for _, record := range response.Records {
			if record.Sequence > sent {
				fresh = append(fresh, record)
			}
		}
		if len(fresh) > 0 {
			if err := stream.Send(&transportv1alpha1.ControlsPage{Records: recordsToWire(fresh)}); err != nil {
				return err
			}
			sent = fresh[len(fresh)-1].Sequence
		}
		select {
		case <-signal:
		case <-ticker.C:
		case frame, ok := <-frames:
			if !ok {
				return nil
			}
			if err := acknowledge(frame); err != nil {
				return refuse(err)
			}
		case <-ctx.Done():
			return nil
		}
		// The next turn is not started before the gap since this one began is over; what the reader
		// acknowledges in it counts for that turn.
		if rest := controlsMinGap - time.Since(began); rest > 0 {
			gap := time.NewTimer(rest)
		waiting:
			for {
				select {
				case <-gap.C:
					break waiting
				case frame, ok := <-frames:
					if !ok {
						gap.Stop()
						return nil
					}
					if err := acknowledge(frame); err != nil {
						gap.Stop()
						return refuse(err)
					}
				case <-ctx.Done():
					gap.Stop()
					return nil
				}
			}
		}
	}
}

// pullLocalControls reads the journal of a pipeline whose authority is this Node. There is no
// stream to push on: the reader runs the same action in process, and waits for an append, or for
// the interval, when the journal has nothing it has not applied. It returns when the pass ends,
// and says whether that was at a record that has to be tried again, see applyControls.
func (b *Bus) pullLocalControls(ctx context.Context, processor *subscription.Processor, pipeline string, cursors map[string]uint64, reported *bool) (stopped bool) {
	for ctx.Err() == nil {
		signal := b.controlSignals.channel(pipeline)
		began := time.Now()
		self := b.network.self()
		response, err := b.peerCall(ctx, self.Authorities[pipeline], coordinateRequest{Action: "controls", Name: pipeline, Cursors: cursors})
		if err != nil {
			return false
		}
		if len(response.Records) > 0 {
			if b.applyControls(ctx, processor, response.Records, cursors, reported) {
				return true
			}
			// What was appended while these were applied is read by the next turn, after the gap.
			pause(ctx, controlsMinGap-time.Since(began))
			continue
		}
		select {
		case <-signal:
		case <-time.After(controlsFeedInterval):
		case <-ctx.Done():
		}
	}
	return true
}

// streamControls reads the journal of a pipeline from its authority on a push stream. The pages
// the authority pushes are applied in order, and each is acknowledged once it is applied and its
// cursor saved. The pass ends when the stream does, or at a record that has to be tried again, see
// applyControls; the caller opens a new stream from the cursor that was saved.
func (b *Bus) streamControls(ctx context.Context, processor *subscription.Processor, authority, pipeline string, cursors map[string]uint64, reported *bool) (stopped bool) {
	peer, err := b.networkPeer(ctx, authority)
	if err != nil {
		return false
	}
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, handle, err := b.client.controls(streamCtx, peer.Endpoint, peer.Certificate)
	if err != nil {
		return false
	}
	defer handle.done()
	cursor, known := cursors[pipeline]
	open := &transportv1alpha1.ControlsFrame{Frame: &transportv1alpha1.ControlsFrame_Open{Open: &transportv1alpha1.ControlsOpen{Peer: b.identity().toWire(), Pipeline: pipeline, Cursor: cursor, Known: known}}}
	if err := stream.Send(open); err != nil {
		_ = handle.failure(err)
		return false
	}
	for {
		page, err := stream.Recv()
		if err != nil {
			_ = handle.failure(err)
			return false
		}
		if page.GetError() != "" {
			return false
		}
		records := recordsFromWire(page.GetRecords())
		if len(records) == 0 {
			continue
		}
		if b.applyControls(streamCtx, processor, records, cursors, reported) {
			return true
		}
		ack := &transportv1alpha1.ControlsFrame{Frame: &transportv1alpha1.ControlsFrame_Ack{Ack: &transportv1alpha1.ControlsAck{Cursor: cursors[pipeline]}}}
		if err := stream.Send(ack); err != nil {
			return false
		}
	}
}
