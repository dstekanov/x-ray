package xray

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// persistedRevision binds the exact persisted object, including its identity
// across delete/recreate. It is an opaque precondition, not authorization.
func persistedRevision(cell *mcell.MemoryCell) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(string(cell.UID)+"\x00"+cell.ResourceVersion)))
}

// persistedEvidenceCell deliberately covers only public derived authored
// MemoryCells. It does not broaden the authority of member tokens or change
// the rules for modifying human, observed or verified knowledge.
func (s *CellSyncer) persistedEvidenceCell(ctx context.Context, namespace, id string) (*mcell.MemoryCell, error) {
	if s == nil || s.apiReader == nil {
		return nil, fmt.Errorf("persisted revision unavailable")
	}
	cell := &mcell.MemoryCell{}
	if err := s.apiReader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: cellResourceName(id)}, cell); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	item := itemOfCell(cell)
	if item.ID != id || item.Scope != memstore.ScopePublic || memstore.RestoredOrigin(item) != OriginDerived || ValidateWrite(item.Kind, item.Confidence) != "" || cell.UID == "" || cell.ResourceVersion == "" {
		return nil, nil
	}
	return cell, nil
}

// appendPersistedEvidence is an opt-in compare-and-set operation. The API
// server's Update is the linearization point; the cache is not mutated before
// the write, and the ordinary reconcile follows the successful update. Never
// retry with a fresh resourceVersion: the caller must reread and re-evaluate.
func (s *CellSyncer) appendPersistedEvidence(ctx context.Context, namespace, id, expected string, refs []string) (*MemoryItem, string) {
	if strings.TrimSpace(id) == "" || expected == "" || len(refs) == 0 {
		return nil, "id, expected_revision and nonempty evidence_refs are required"
	}
	for _, ref := range refs {
		if strings.TrimSpace(ref) == "" {
			return nil, "evidence_refs must not contain empty ids"
		}
	}
	cell, err := s.persistedEvidenceCell(ctx, namespace, id)
	if err != nil {
		return nil, "persisted revision unavailable"
	}
	if cell == nil {
		return nil, "not found"
	}
	if persistedRevision(cell) != expected {
		return nil, "revision_conflict"
	}
	if !itemOfCell(cell).IsActive() || cell.DeletionTimestamp != nil {
		return nil, "target is not active"
	}
	// Keep existing refs in order, adding each supplied ref at most once.
	changed := false
	for _, ref := range refs {
		if !slices.Contains(cell.Spec.EvidenceRefs, ref) {
			cell.Spec.EvidenceRefs = append(cell.Spec.EvidenceRefs, ref)
			changed = true
		}
	}
	if changed {
		cell.Spec.UpdatedAt = metav1.Now()
		if err := s.Update(ctx, cell); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				return nil, "revision_conflict"
			}
			// A transport error may mean the write committed but the response was
			// lost. Never report success; the caller must reconcile with a read.
			return nil, "write outcome unconfirmed; fetch persisted revision again"
		}
	}
	item := viewOf(itemOfCell(cell))
	item.Revision = persistedRevision(cell)
	return item, ""
}
