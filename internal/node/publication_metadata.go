package node

import (
	"bytes"

	"xdts.io/mysql/internal/node/journal"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const maxPublicationMetadata = 64
const maxPublicationMetadataBytes = 128 << 20

type publicationMetadata struct {
	id         string
	body       []byte
	pipelineID string
	kind       string
	stage      string
	revision   uint64
	epoch      uint64
	generation uint64
	leadership string
}

func (n *runtimeOwner) metadataForPublication(job journal.Publication) (publicationMetadata, bool, error) {
	for index, metadata := range n.publicationMetadataCache {
		if metadata.id != job.ID {
			continue
		}
		// Publication bodies are immutable after insertion. The owner and
		// publisher only read them. A replacement must use a new slice; exact
		// comparison also accepts the independent copy made by save rollback.
		if bytes.Equal(metadata.body, job.Body) {
			metadata.body = job.Body
			n.publicationMetadataCache[index].body = job.Body
			return metadata, true, nil
		}
		n.forgetPublicationMetadata(index)
		break
	}
	envelope, err := runtimev1alpha1.DecodeEnvelope(job.Body)
	if err != nil {
		return publicationMetadata{}, false, err
	}
	metadata, err := publicationMetadataFromEnvelope(envelope)
	if err != nil {
		return publicationMetadata{}, false, err
	}
	metadata.id, metadata.body = job.ID, job.Body
	if envelope.Kind == runtimev1alpha1.KindData {
		n.rememberPublicationMetadata(metadata)
	}
	return metadata, false, nil
}

func (m publicationMetadata) sameDelivery(other publicationMetadata) bool {
	return m.pipelineID == other.pipelineID && m.kind == other.kind && m.revision == other.revision &&
		m.stage == other.stage && m.epoch == other.epoch && m.generation == other.generation && m.leadership == other.leadership
}

func (n *runtimeOwner) forgetPublicationMetadata(index int) {
	n.publicationMetadataBytes -= len(n.publicationMetadataCache[index].body)
	copy(n.publicationMetadataCache[index:], n.publicationMetadataCache[index+1:])
	n.publicationMetadataCache[len(n.publicationMetadataCache)-1] = publicationMetadata{}
	n.publicationMetadataCache = n.publicationMetadataCache[:len(n.publicationMetadataCache)-1]
}

func (n *runtimeOwner) rememberPublicationMetadata(metadata publicationMetadata) {
	if len(metadata.body) > maxPublicationMetadataBytes {
		return
	}
	for len(n.publicationMetadataCache) > 0 && (len(n.publicationMetadataCache) >= maxPublicationMetadata || n.publicationMetadataBytes+len(metadata.body) > maxPublicationMetadataBytes) {
		n.forgetPublicationMetadata(0)
	}
	// This cache is owner-private performance metadata, never checkpoint
	// authority. Keeping the immutable body allows exact replacement checks.
	n.publicationMetadataCache = append(n.publicationMetadataCache, metadata)
	n.publicationMetadataBytes += len(metadata.body)
}

func (n *runtimeOwner) sweepPublicationMetadata() {
	for index := 0; index < len(n.publicationMetadataCache); {
		metadata := n.publicationMetadataCache[index]
		job, exists := n.state.Outbox[metadata.id]
		if !exists || job.BatchID == "" {
			n.forgetPublicationMetadata(index)
			continue
		}
		index++
	}
}

func publicationMetadataFromEnvelope(envelope *runtimev1alpha1.Envelope) (publicationMetadata, error) {
	metadata := publicationMetadata{pipelineID: envelope.PipelineId, kind: envelope.Kind, revision: envelope.Revision}
	if envelope.Kind == runtimev1alpha1.KindData {
		var batch datav1alpha1.DataBatch
		if err := envelope.DecodePayload(&batch); err != nil {
			return publicationMetadata{}, err
		}
		metadata.stage, metadata.epoch, metadata.generation, metadata.leadership = batch.Stage, batch.Epoch, batch.Generation, batch.Leadership
	}
	return metadata, nil
}
