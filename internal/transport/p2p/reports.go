package p2p

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"xdts.io/mysql/internal/transport"
	transportv1 "xdts.io/mysql/proto/transport/v1alpha1"

	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// reportWindowBatches is how many batches one report stream carries at once, and
	// reportWindowBytes how many bytes of reports it carries at once. The first batch is always
	// sent, whatever its size; the next is added only while both bounds allow, so a window never
	// holds more than a few megabytes of reports besides one large report.
	reportWindowBatches = 4
	reportWindowBytes   = 8 << 20
)

// queueReport accepts ownership only after the immutable body and its permanent
// handoff receipt commit. Offline events are never coalesced; only a spool that is over its
// limit drops reports, the ones that a Manager misses least first.
func (b *Bus) queueReport(ctx context.Context, route string, body []byte) error {
	return b.PublishReports(ctx, []transport.Report{{Route: route, Body: body}})
}

// PublishReports accepts one bounded group in a single local transaction. A spool that the
// group takes over its limit drops reports in the same transaction, the ones that a Manager
// misses least first, and never the acknowledgements of commands and configurations.
func (b *Bus) PublishReports(ctx context.Context, reports []transport.Report) error {
	if len(reports) == 0 || len(reports) > 256 {
		return errInvalid
	}
	rows := make([]reportRow, len(reports))
	total := 0
	for i, report := range reports {
		row, err := b.reportRecord(report.Route, report.Body)
		if err != nil {
			return err
		}
		rows[i] = row
		total += len(report.Body)
	}
	if len(reports) > 1 && total > 32<<20 {
		return errInvalid
	}
	var drops reportDrops
	err := b.inbox.db.Transaction(ctx, func(tx *gorm.DB) error {
		var added int64
		for _, row := range rows {
			var previous reportReceiptRow
			err := tx.First(&previous, "id = ?", row.ID).Error
			if err == nil {
				if previous.Digest != digest(row.Body) {
					return errInvalid
				}
				continue
			}
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
			if err := tx.Create(&reportReceiptRow{ID: row.ID, Digest: digest(row.Body), Sequence: row.Sequence}).Error; err != nil {
				return err
			}
			added += reportCost(len(row.Body))
		}
		if added == 0 {
			return nil
		}
		var err error
		drops, err = b.keepReportSpool(tx, added)
		return err
	})
	if err != nil {
		return err
	}
	b.reportDropNotes.note(time.Now(), drops, reportSpoolLimit)
	return nil
}

// ReplayReports advances only a Manager-confirmed prefix. The Reporter module
// serializes calls; network waits never hold the local SQLite transaction.
//
// The batches of one call travel on one report stream, in order, and the Manager confirms them
// one after another: each acknowledgement confirms the prefix of the stream through its batch,
// and is applied before the next, so that what the spool drops is only what a Manager committed.
func (b *Bus) ReplayReports(ctx context.Context) (bool, error) {
	batches, err := b.nextReportWindow(ctx)
	if err != nil || len(batches) == 0 {
		return false, err
	}
	// A single report may be as large as a data batch, so the bound follows the size
	// of what is sent, not only the base timeout.
	total := 0
	for _, batch := range batches {
		total += batch.bodyBytes()
	}
	bounded, cancel := context.WithTimeout(ctx, transport.PublishBudget(b.config.PublishTimeout, total))
	defer cancel()
	acks, err := b.transmitReports(bounded, batches)
	for i, ack := range acks {
		if confirmErr := b.confirmReports(bounded, batches[i], ack); confirmErr != nil {
			return false, confirmErr
		}
	}
	return err == nil, err
}

func (b *Bus) reportRecord(route string, body []byte) (reportRow, error) {
	var row reportRow
	envelope, err := runtimev1alpha1.DecodeEnvelope(body)
	if err != nil || envelope.NodeId != b.principal.ID || !envelope.Verify(b.config.Token) || route != "manager."+envelope.Kind+"."+b.principal.ID {
		return row, errForbidden
	}
	switch envelope.Kind {
	case runtimev1alpha1.KindHello, runtimev1alpha1.KindHeartbeat, runtimev1alpha1.KindStatus, runtimev1alpha1.KindMetrics, runtimev1alpha1.KindLog, runtimev1alpha1.KindCommandAck, runtimev1alpha1.KindConfigAck:
	default:
		return row, errInvalid
	}
	row = reportRow{ID: digest([]byte(envelope.Id)), Route: route, Body: body, Class: envelope.Kind, Version: envelope.Revision}
	return row, nil
}

// nextReportWindow reads the batches that go on one report stream: the first batch after what
// the Manager confirmed, then those that follow it, while the window has room.
func (b *Bus) nextReportWindow(ctx context.Context) ([]ReportBatch, error) {
	var batches []ReportBatch
	var after uint64
	room := reportWindowBytes
	for len(batches) < reportWindowBatches {
		batch, err := b.nextReportsAfter(ctx, after, len(batches) > 0, room)
		if err != nil {
			return nil, err
		}
		if len(batch.Records) == 0 {
			break
		}
		batches = append(batches, batch)
		after = batch.Records[len(batch.Records)-1].Sequence
		if room -= batch.bodyBytes(); room <= 0 {
			break
		}
	}
	return batches, nil
}

// nextReportsAfter reads the batch that follows the reports through sequence after, or the first
// that was not confirmed when after is behind it. A batch that is not the first of its window
// is left out when its first report does not fit in room, so that the window does not grow by
// a report that was read only to be sent alone later.
func (b *Bus) nextReportsAfter(ctx context.Context, after uint64, windowed bool, room int) (ReportBatch, error) {
	batch := ReportBatch{NodeID: b.principal.ID}
	err := b.inbox.db.WithORM(ctx, func(tx *gorm.DB) error {
		var stream reportStreamRow
		if err := tx.First(&stream, "id = ?", 1).Error; err != nil {
			return err
		}
		batch.Stream = stream.Stream
		start := max(stream.Ack, after)
		// Budget metadata first; reading 64 maximum-size bodies before choosing
		// a prefix would allocate gigabytes in the business Node process.
		var sizes []struct {
			Sequence uint64
			Size     int
		}
		if err := tx.Model(&reportRow{}).Where("sequence > ?", start).Select("sequence, LENGTH(body) AS size").Order("sequence").Limit(maxReportRecords).Scan(&sizes).Error; err != nil {
			return err
		}
		var through uint64
		size := 0
		for index, row := range sizes {
			if row.Size <= 0 || row.Size > runtimev1alpha1.MaxWireSize {
				return errInvalid
			}
			if index == 0 && windowed && row.Size > room {
				break
			}
			if index > 0 && size+row.Size > reportBatchBytes {
				break
			}
			size, through = size+row.Size, row.Sequence
		}
		if through == 0 {
			return nil
		}
		var rows []reportRow
		if err := tx.Where("sequence > ? AND sequence <= ?", start, through).Order("sequence").Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			batch.Records = append(batch.Records, ReportRecord{Sequence: row.Sequence, Body: row.Body})
		}
		return nil
	})
	return batch, err
}

func (b *Bus) confirmReports(ctx context.Context, batch ReportBatch, ack *ReportAck) error {
	if ack == nil || len(batch.Records) == 0 || ack.Stream != batch.Stream || ack.Sequence != batch.Records[len(batch.Records)-1].Sequence {
		return errInvalid
	}
	return b.inbox.db.Transaction(ctx, func(tx *gorm.DB) error {
		var stream reportStreamRow
		if err := tx.First(&stream, "id = ?", 1).Error; err != nil {
			return err
		}
		if stream.Stream != ack.Stream || stream.Ack > ack.Sequence {
			return errInvalid
		}
		// What the Manager confirmed leaves the spool, and its cost leaves the size that the stream
		// keeps of it. The cost is read from the rows that are there: a report that was dropped
		// while it was on its way is not, and costs nothing to take off.
		freed, err := reportsCost(tx, "sequence <= ?", ack.Sequence)
		if err != nil {
			return err
		}
		if err := tx.Model(&stream).Updates(map[string]any{"ack": ack.Sequence, "bytes": max(stream.Bytes-freed, 0)}).Error; err != nil {
			return err
		}
		if err := tx.Where("sequence <= ?", ack.Sequence).Delete(&reportRow{}).Error; err != nil {
			return err
		}
		// The receipts of the reports that were confirmed long ago have done what they are for.
		return b.sweepReportReceipts(tx, ack.Sequence)
	})
}

// transmitReports signs each batch and sends them sequentially on one telemetry
// lane to the first Manager that takes them, waiting for each durable result.
// It returns the acknowledgements it received, in order; a Manager that confirmed
// some of the batches before it failed is not asked again for those, and the rest wait for the
// next call.
func (b *Bus) transmitReports(ctx context.Context, batches []ReportBatch) ([]*ReportAck, error) {
	signed := make([]signedBatch, len(batches))
	for i, batch := range batches {
		body, err := batch.Marshal()
		if err != nil {
			return nil, err
		}
		auth, err := authenticate(b.principal.ID, b.config.Token, body)
		if err != nil {
			return nil, err
		}
		signed[i] = signedBatch{auth: auth, payload: body}
	}
	directory, ready, err := b.diagnosticDirectory(ctx)
	if err != nil || !ready {
		return nil, transport.ErrUnavailable
	}
	var failure error = transport.ErrUnavailable
	for _, endpoint := range b.config.Managers {
		for _, peer := range directory.view.Peers {
			if !peer.Principal.Manager || peer.Endpoint != endpoint {
				continue
			}
			x, err := b.businessLane(ctx, peer.Principal.ID, SessionTelemetryLane)
			if err != nil {
				failure = err
				continue
			}
			var acks []*ReportAck
			for i, batch := range signed {
				header, err := proto.Marshal(&transportv1.SignedHeader{Authentication: batch.auth.toWire(), PayloadSize: uint64(len(batch.payload))})
				if err != nil {
					return acks, err
				}
				ack, err := x.exchange(ctx, transportv1.SessionRecord_REPORT, header, batch.payload)
				if err != nil {
					failure = err
					break
				}
				expected := batches[i]
				if ack.Stream != expected.Stream || ack.Sequence != expected.Records[len(expected.Records)-1].Sequence {
					x.cancel()
					return acks, errInvalid
				}
				acks = append(acks, &ReportAck{Stream: ack.Stream, Sequence: ack.Sequence})
			}
			if len(acks) == len(signed) {
				return acks, nil
			}
			if len(acks) > 0 {
				return acks, failure
			}
		}
	}
	return nil, failure
}

func prepareReportStream(tx *gorm.DB, nodeID string) error {
	if err := tx.AutoMigrate(&reportRow{}, &reportStreamRow{}, &reportReceiptRow{}); err != nil {
		return err
	}
	return initializeReportStream(tx, nodeID)
}

func initializeReportStream(tx *gorm.DB, nodeID string) error {
	var stream reportStreamRow
	err := tx.First(&stream, "id = ?", 1).Error
	if err == nil {
		if stream.NodeID != nodeID || !validReportStream(stream.Stream) {
			return errInvalid
		}
		return nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	// An existing spool must have a stream identity before it can be acknowledged.
	for _, table := range []any{&reportRow{}, &reportReceiptRow{}} {
		var present int
		result := tx.Model(table).Select("1").Limit(1).Scan(&present)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected > 0 {
			return errors.New("report spool has no stream identity")
		}
	}
	return tx.Create(&reportStreamRow{ID: 1, NodeID: nodeID, Stream: metav1.NewID()}).Error
}
