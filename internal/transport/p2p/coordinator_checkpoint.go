package p2p

import (
	"bytes"
	"errors"
	"slices"
	"sort"
	"strings"

	"gorm.io/gorm"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/transport"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (p Principal) validateControl(pipeline string, body []byte, baseline bool) (string, error) {
	if !metav1.ValidID(pipeline) || len(body) == 0 || len(body) > maxControlSize {
		return "", errInvalid
	}
	envelope, err := runtimev1alpha1.DecodeEnvelope(body)
	if err != nil || envelope.Kind != runtimev1alpha1.KindControl || envelope.PipelineId != pipeline || envelope.NodeId != p.ID {
		return "", errForbidden
	}
	control := envelope.GetControl()
	if control == nil || control.PipelineId != pipeline {
		return "", errInvalid
	}
	if baseline && control.Kind != "STATE" && control.Kind != "CLAIM" {
		return "", errInvalid
	}
	switch control.Kind {
	case "CLAIM", "STATE", iproto.ControlReceiptJobDone:
		if !slices.Contains(p.SelectPipelines, pipeline) {
			return "", errForbidden
		}
	case "COMMIT", "COMMIT_FAILED", "CLAIM_ACK", "CLAIM_REJECT":
		if !slices.Contains(p.LoadPipelines, pipeline) {
			return "", errForbidden
		}
	case "BARRIER", "QUERY":
		if !slices.Contains(p.Pipelines, pipeline) {
			return "", errForbidden
		}
	default:
		return "", errInvalid
	}
	return control.Kind, nil
}

func (c *Coordinator) appendControl(tx *gorm.DB, pipeline string, p Principal, r coordinateRequest) error {
	kind, err := p.validateControl(pipeline, r.Body, false)
	if err != nil {
		return err
	}
	if int64(len(r.Body)) != r.Size || digest(r.Body) != r.Digest {
		return errInvalid
	}
	if kind == "CLAIM" && r.Lease.Name != "source."+pipeline {
		return transport.ErrLeaseLost
	}
	// Register before appending a possible wait marker. Its immutable seed is
	// captured here, so future compaction cannot make a late first fetch jump
	// over this process's BARRIER even if the latest baseline is already newer.
	if _, err := c.reader(tx, p.ID, pipeline); err != nil {
		return err
	}
	id := digest([]byte(r.Route + "/" + r.Digest))
	var receipt controlReceiptRow
	err = tx.First(&receipt, "digest = ?", id).Error
	if err == nil {
		var retained int64
		if err := tx.Model(&journalRow{}).Where("sequence = ?", receipt.Sequence).Count(&retained).Error; err != nil {
			return err
		}
		if retained > 0 {
			return nil
		}
		// A stage journal can replay the same COMMIT after compaction. Keep
		// queued duplicates coalesced, but re-broadcast an already retired one
		// so a recovering source can receive its batch-level acknowledgement.
	}
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	row := journalRow{Pipeline: pipeline, Body: r.Body}
	if err := tx.Create(&row).Error; err != nil {
		return err
	}
	return tx.Save(&controlReceiptRow{Digest: id, Pipeline: pipeline, Sequence: row.Sequence}).Error
}

func (c *Coordinator) checkpoint(tx *gorm.DB, now int64, p Principal, peer peerRow, r coordinateRequest, out *coordinateResponse) error {
	if !metav1.ValidID(r.Name) || r.Lease.Name != "source."+r.Name || !slices.Contains(p.SelectPipelines, r.Name) {
		return errForbidden
	}
	lease, err := c.checkedLease(tx, now, peer, r.Lease)
	if err != nil {
		return err
	}
	var baseline checkpointRow
	err = tx.First(&baseline, "pipeline = ?", r.Name).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	if r.Action == "pending" {
		var count int64
		err := tx.Model(&journalRow{}).Where("pipeline = ? AND sequence > ?", r.Name, baseline.Through).Count(&count).Error
		out.Pending = count > 0
		return err
	}
	if r.Action == "compact" {
		if _, err := p.validateControl(r.Name, r.Body, true); err != nil {
			return err
		}
		if r.Through != lease.RecoveredThrough || r.Through < baseline.Through {
			return errInvalid
		}
		baseline = checkpointRow{Pipeline: r.Name, Through: r.Through, Floor: baseline.Floor, Body: r.Body}
		if err := tx.Save(&baseline).Error; err != nil {
			return err
		}
		return c.gcControls(tx, now, &baseline)
	}
	return c.recover(tx, r, baseline, lease, out)
}

const (
	// maxRecoverPageBytes bounds the budget a request may ask for: 8 MiB of control
	// records, plus the baseline, stay well inside maxRPCReply once encoded.
	maxRecoverPageBytes = 8 << 20
	// maxRecoverPageRows bounds how many records one page is chosen from.
	maxRecoverPageRows = 1024
)

// recover returns the baseline and the journal records after it. Only a recovery
// that has been read to its end is recorded as the lease's recovered prefix: that
// record is what lets Compact release the prefix, and a reader that stopped halfway
// has not seen all of it.
func (c *Coordinator) recover(tx *gorm.DB, r coordinateRequest, baseline checkpointRow, lease leaseRow, out *coordinateResponse) error {
	// A continuation cursor must follow the baseline, even after compaction.
	if r.PageBytes <= 0 || r.PageBytes > maxRecoverPageBytes || r.After != 0 && r.After <= baseline.Through {
		return errInvalid
	}
	after := max(baseline.Through, r.After)
	through := baseline.Through
	var markerSequence uint64
	if len(r.Marker) > 0 {
		var marker journalRow
		id := digest([]byte("control." + r.Name + "/" + digest(r.Marker)))
		var receipt controlReceiptRow
		if tx.First(&receipt, "digest = ? AND pipeline = ?", id, r.Name).Error != nil || tx.First(&marker, "sequence = ?", receipt.Sequence).Error != nil || !bytes.Equal(marker.Body, r.Marker) || marker.Sequence < baseline.Through {
			return errInvalid
		}
		through, markerSequence = marker.Sequence, marker.Sequence
	}
	rowsAfter := func() *gorm.DB {
		query := tx.Where("pipeline = ? AND sequence > ?", r.Name, after)
		if markerSequence != 0 {
			query = query.Where("sequence <= ?", markerSequence)
		}
		return query.Order("sequence")
	}
	rows, more, err := recoverPage(rowsAfter, r.PageBytes)
	if err != nil {
		return err
	}
	if len(baseline.Body) > 0 && r.After == 0 {
		out.Records = append(out.Records, controlRecord{Sequence: baseline.Through, Pipeline: r.Name, Body: baseline.Body})
	}
	last := after
	for _, row := range rows {
		out.Records = append(out.Records, controlRecord{Sequence: row.Sequence, Pipeline: row.Pipeline, Body: row.Body})
		last = row.Sequence
		through = max(through, row.Sequence)
	}
	if more {
		// The next page starts after the last record of this one.
		out.Through, out.More = last, true
		return nil
	}
	// The last page may hold no record at all, when the reader was already at the
	// end of the journal: the prefix it has read still ends at its cursor.
	through = max(through, last)
	out.Through = through
	return tx.Model(&lease).Update("recovered_through", through).Error
}

func (c *Coordinator) controls(tx *gorm.DB, now int64, p Principal, r coordinateRequest, out *coordinateResponse) error {
	if p.Manager {
		return errForbidden
	}
	for _, pipeline := range p.Pipelines {
		if r.Name != "" && r.Name != pipeline {
			continue
		}
		cursor, known := r.Cursors[pipeline]
		reader, err := c.reader(tx, p.ID, pipeline)
		if err != nil {
			return err
		}
		if known && cursor > reader.Sequence {
			if err := tx.Model(&reader).Update("sequence", cursor).Error; err != nil {
				return err
			}
		}
		var baseline checkpointRow
		err = tx.First(&baseline, "pipeline = ?", pipeline).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		seedThrough, seedBody := reader.SeedThrough, reader.SeedBody
		// A saved cursor and its seed can both predate the retained journal.
		// Use the compacted checkpoint when the seed cannot bridge that gap.
		if max(cursor, seedThrough) < baseline.Floor {
			seedThrough, seedBody = baseline.Through, baseline.Body
		}
		if len(seedBody) > 0 && (!known || cursor < seedThrough) {
			out.Records = append(out.Records, controlRecord{Sequence: seedThrough, Pipeline: pipeline, Body: seedBody})
			cursor = seedThrough
		}
		var rows []journalRow
		if err := tx.Where("pipeline = ? AND sequence > ?", pipeline, cursor).Order("sequence").Limit(32).Find(&rows).Error; err != nil {
			return err
		}
		for _, record := range rows {
			out.Records = append(out.Records, controlRecord{Sequence: record.Sequence, Pipeline: pipeline, Body: record.Body})
		}
		if len(baseline.Body) > 0 {
			if err := c.gcControls(tx, now, &baseline); err != nil {
				return err
			}
		}
	}
	sort.SliceStable(out.Records, func(i, j int) bool { return out.Records[i].Sequence < out.Records[j].Sequence })
	size, limit := 0, 0
	for limit < len(out.Records) && limit < 128 {
		size += len(out.Records[limit].Body)
		if size > 4<<20 && limit > 0 {
			break
		}
		limit++
	}
	out.Records = out.Records[:limit]
	return nil
}

// reader records an immutable starting baseline in the same transaction that
// first registers this reader. Its acknowledgement floor protects every later
// journal record until this reader consumes it, including its own wait markers.
func (c *Coordinator) reader(tx *gorm.DB, peer, pipeline string) (cursorRow, error) {
	id := digest([]byte(peer + "/" + pipeline))
	var row cursorRow
	err := tx.First(&row, "id = ?", id).Error
	if err == nil {
		return row, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return row, err
	}
	var baseline checkpointRow
	err = tx.First(&baseline, "pipeline = ?", pipeline).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return row, err
	}
	row = cursorRow{ID: id, Peer: peer, Pipeline: pipeline, Sequence: baseline.Through, SeedThrough: baseline.Through, SeedBody: baseline.Body}
	return row, tx.Create(&row).Error
}

// gcControls releases only a compacted prefix all live readers have processed.
// Keeping slower readers' barriers prevents a baseline from swallowing a live
// control wait. A restarted reader below Floor receives the complete baseline.
func (c *Coordinator) gcControls(tx *gorm.DB, now int64, baseline *checkpointRow) error {
	var cursors []cursorRow
	if err := tx.Model(&cursorRow{}).Joins("JOIN xdts_p2p_peer ON xdts_p2p_peer.id = xdts_p2p_cursor.peer").Where("xdts_p2p_cursor.pipeline = ? AND xdts_p2p_peer.expires > ?", baseline.Pipeline, now).Find(&cursors).Error; err != nil {
		return err
	}
	floor := baseline.Through
	for _, row := range cursors {
		floor = min(floor, row.Sequence)
	}
	// Sweep receipts in bounded batches once their journal rows can be released.
	if err := sweepReceipts(tx, "xdts_p2p_control_receipt", "digest", "", "pipeline = ? AND sequence <= ?", baseline.Pipeline, max(floor, baseline.Floor)); err != nil {
		return err
	}
	if floor <= baseline.Floor {
		return nil
	}
	if err := tx.Where("pipeline = ? AND sequence <= ?", baseline.Pipeline, floor).Delete(&journalRow{}).Error; err != nil {
		return err
	}
	baseline.Floor = floor
	return tx.Model(baseline).Update("floor", floor).Error
}

func (c *Coordinator) topology(tx *gorm.DB, now int64, p Principal, r coordinateRequest, out *coordinateResponse) error {
	if len(r.Specs) > 1024 {
		return errInvalid
	}
	for _, spec := range r.Specs {
		health := transport.QueueHealth{Name: spec.Name}
		if spec.Checkpoint {
			if !metav1.ValidID(spec.Name) || !p.Manager && !slices.Contains(p.Pipelines, spec.Name) {
				return errForbidden
			}
			var baseline checkpointRow
			err := tx.First(&baseline, "pipeline = ?", spec.Name).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			var count int64
			if err := tx.Model(&journalRow{}).Where("pipeline = ? AND sequence > ?", spec.Name, baseline.Through).Count(&count).Error; err != nil {
				return err
			}
			health.Exists = len(baseline.Body) > 0 || count > 0
			health.Messages = int(count)
		} else {
			if !p.allowsQueue(spec.Name) {
				return errForbidden
			}
			var count int64
			if err := tx.Model(&bindingRow{}).Joins("JOIN xdts_p2p_peer ON xdts_p2p_peer.id = xdts_p2p_binding.peer AND xdts_p2p_peer.session = xdts_p2p_binding.session").Where("xdts_p2p_binding.queue = ? AND xdts_p2p_peer.expires > ? AND xdts_p2p_binding.expires > ?", spec.Name, now, now).Count(&count).Error; err != nil {
				return err
			}
			health.Exists = count > 0
			health.Consumers = int(count)
		}
		out.Health = append(out.Health, health)
	}
	// Live subscriptions recreate registrations themselves. An absent checkpoint
	// cannot be synthesized: its signed baseline is owned by the source worker.
	if r.Action == "restore" {
		for _, health := range out.Health {
			if !health.Exists && !strings.HasPrefix(health.Name, "node.") {
				return transport.ErrUnroutable
			}
		}
	}
	return nil
}

// recoverPage reads the next page of the journal: as many records as fit in budget
// bytes, but at least one. It reports whether records remain beyond the page. The
// sizes are read first, so choosing a page never loads more than the page itself.
func recoverPage(rowsAfter func() *gorm.DB, budget int64) ([]journalRow, bool, error) {
	var sizes []struct {
		Sequence uint64
		Size     int64
	}
	if err := rowsAfter().Model(&journalRow{}).Select("sequence, LENGTH(body) AS size").Limit(maxRecoverPageRows + 1).Scan(&sizes).Error; err != nil {
		return nil, false, err
	}
	chosen, size := 0, int64(0)
	for chosen < len(sizes) && chosen < maxRecoverPageRows && (chosen == 0 || size+sizes[chosen].Size <= budget) {
		size += sizes[chosen].Size
		chosen++
	}
	if chosen == 0 {
		return nil, false, nil
	}
	var rows []journalRow
	if err := rowsAfter().Where("sequence <= ?", sizes[chosen-1].Sequence).Find(&rows).Error; err != nil {
		return nil, false, err
	}
	return rows, chosen < len(sizes), nil
}
