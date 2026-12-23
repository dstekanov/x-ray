# Guarded evidence enrichment

**Status:** Proposed, branch prototype — [ADR-072](../adr/072-guarded-evidence-update.md).

- Review the narrow persisted public-derived contract against a generic conditional exact-ID update.
- Run `KUBEBUILDER_ASSETS=<envtest assets> go test ./internal/xray -run TestNativeEvidenceCAS_Envtest -count=3` and the standard checks.
- Before claiming full deployment protection: verify real watches, independent replicas, async legacy persistence interference, and restart/restore behavior. No unguarded compatibility change in this slice.
