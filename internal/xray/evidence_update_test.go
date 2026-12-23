package xray

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	sdk "github.com/triageagent-dev/x-ray/v2/pkg/xray"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func evidenceFixture(id string) *mcell.MemoryCell {
	return &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: cellResourceName(id), Namespace: "default"},
		Spec:       mcell.MemoryCellSpec{ID: id, Kind: "stable_fact", Scope: "public", Title: "Diverter dwell", Content: "17 ms", Confidence: "high", Status: "active", Origin: OriginDerived, CreatedAt: metav1.Now(), UpdatedAt: metav1.Now(), EvidenceRefs: []string{"e1"}},
	}
}

func evidenceSDK(t *testing.T, c client.Client) *sdk.Client {
	t.Helper()
	mem := NewMemoryStore()
	s := NewCellSyncer(c, mem, zerolog.Nop())
	s.SetAPIReader(c)
	srv := httptest.NewServer(NewMCPServer(mem, zerolog.Nop(), func() string { return testMCPToken }, nil, s, "default", nil, 0, 0, 0))
	t.Cleanup(srv.Close)
	cli, err := sdk.Connect(context.Background(), srv.URL+"/mcp", sdk.WithToken(testMCPToken))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func checkEvidenceCAS(t *testing.T, c client.Client) {
	t.Helper()
	ctx := context.Background()
	a, b := evidenceSDK(t, c), evidenceSDK(t, c) // separate serving stores
	fetch := func(cli *sdk.Client, id string) sdk.Item {
		t.Helper()
		items, err := cli.FetchPersisted(ctx, []string{id})
		require.NoError(t, err)
		require.Len(t, items, 1)
		require.NotEmpty(t, items[0].Revision)
		return items[0]
	}
	// Both clients read the same persisted revision. The first committed update
	// changes the token, even if it has the same second-granularity timestamp.
	x, y := fetch(a, "c1"), fetch(b, "c1")
	require.Equal(t, x.Revision, y.Revision)
	first, err := a.AppendEvidence(ctx, "c1", x.Revision, []string{"e2", "e2"})
	require.NoError(t, err)
	require.Equal(t, []string{"e1", "e2"}, first.EvidenceRefs)
	require.NotEqual(t, x.Revision, first.Revision)
	_, err = b.AppendEvidence(ctx, "c1", y.Revision, []string{"e3"})
	require.True(t, sdk.IsRevisionConflict(err), "%v", err)
	fresh := fetch(b, "c1")
	require.Equal(t, first.EvidenceRefs, fresh.EvidenceRefs)
	second, err := b.AppendEvidence(ctx, "c1", fresh.Revision, []string{"e3"})
	require.NoError(t, err)
	require.Equal(t, []string{"e1", "e2", "e3"}, second.EvidenceRefs)
	noOp, err := b.AppendEvidence(ctx, "c1", second.Revision, []string{"e3"})
	require.NoError(t, err)
	require.Equal(t, second.Revision, noOp.Revision)

	// Two simultaneous guarded requests share one revision; exactly one may commit.
	outcomes := make(chan error, 2)
	go func() { _, err := a.AppendEvidence(ctx, "c1", second.Revision, []string{"e4"}); outcomes <- err }()
	go func() { _, err := b.AppendEvidence(ctx, "c1", second.Revision, []string{"e5"}); outcomes <- err }()
	firstErr, secondErr := <-outcomes, <-outcomes
	require.True(t, (firstErr == nil && sdk.IsRevisionConflict(secondErr)) || (secondErr == nil && sdk.IsRevisionConflict(firstErr)), "%v, %v", firstErr, secondErr)

	// A correction on the authoritative CR precludes a stale enrichment. An
	// evidence-only call cannot retransmit obsolete claim text in any case.
	old := fetch(a, "c1")
	cell := &mcell.MemoryCell{}
	key := client.ObjectKey{Namespace: "default", Name: cellResourceName("c1")}
	require.NoError(t, c.Get(ctx, key, cell))
	cell.Spec.Content = "19 ms"
	cell.Spec.EvidenceRefs = []string{"ec"}
	require.NoError(t, c.Update(ctx, cell))
	_, err = a.AppendEvidence(ctx, "c1", old.Revision, []string{"e2"})
	require.True(t, sdk.IsRevisionConflict(err), "%v", err)
	corrected := fetch(b, "c1")
	require.Equal(t, "19 ms", corrected.Content)
	require.Equal(t, []string{"ec"}, corrected.EvidenceRefs)
	require.NoError(t, c.Get(ctx, key, cell))
	cell.Spec.Status = "superseded"
	require.NoError(t, c.Update(ctx, cell))
	retired := fetch(b, "c1")
	_, err = b.AppendEvidence(ctx, "c1", retired.Revision, []string{"e4"})
	require.ErrorContains(t, err, "target is not active")
	require.Equal(t, retired, fetch(a, "c1"))
	_, err = a.AppendEvidence(ctx, "missing", retired.Revision, []string{"e4"})
	require.True(t, sdk.IsNotFound(err), "%v", err)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKey{Namespace: "default", Name: cellResourceName("missing")}, &mcell.MemoryCell{})))
}

func TestNativeEvidenceCAS_Fake(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, mcell.AddToScheme(scheme))
	cell := evidenceFixture("c1")
	cell.UID = "fixture-uid"
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cell).Build()
	checkEvidenceCAS(t, c)
}

func TestNativeEvidenceCAS_UnsupportedTargets(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, mcell.AddToScheme(scheme))
	private, human, observed := evidenceFixture("private"), evidenceFixture("human"), evidenceFixture("observed")
	private.Spec.Scope = "private"
	human.Spec.Origin = OriginHuman
	observed.Spec.Origin = OriginObserved
	for _, cell := range []*mcell.MemoryCell{private, human, observed} {
		cell.UID = types.UID("fixture-" + cell.Spec.ID)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(private, human, observed).Build()
	cli := evidenceSDK(t, c)
	ctx := context.Background()
	items, err := cli.FetchPersisted(ctx, []string{"private", "human", "observed"})
	require.NoError(t, err)
	require.Empty(t, items)
	for _, cell := range []*mcell.MemoryCell{private, human, observed} {
		_, err := cli.AppendEvidence(ctx, cell.Spec.ID, "guessed-revision", []string{"e2"})
		require.True(t, sdk.IsNotFound(err), "%v", err)
		after := &mcell.MemoryCell{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cell), after))
		require.Equal(t, []string{"e1"}, after.Spec.EvidenceRefs)
	}
}

func TestNativeEvidenceCAS_PersistFailure(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, mcell.AddToScheme(scheme))
	cell := evidenceFixture("c1")
	cell.UID = "fixture-uid"
	backend := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cell).Build()
	failing := interceptor.NewClient(backend, interceptor.Funcs{
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return errors.New("injected unavailable storage")
		},
	})
	cli := evidenceSDK(t, failing)
	ctx := context.Background()
	before, err := cli.FetchPersisted(ctx, []string{"c1"})
	require.NoError(t, err)
	require.Len(t, before, 1)
	_, err = cli.AppendEvidence(ctx, "c1", before[0].Revision, []string{"e2"})
	require.ErrorContains(t, err, "write outcome unconfirmed")
	after, err := cli.FetchPersisted(ctx, []string{"c1"})
	require.NoError(t, err)
	require.Equal(t, before, after)
}

// Opt-in integration: real API server/etcd, two Native MCP handlers and the SDK.
// KUBEBUILDER_ASSETS points to the same envtest assets used by hack/devenv.
func TestNativeEvidenceCAS_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run the real Kubernetes control")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd"}, ErrorIfCRDPathMissing: true}
	env.ControlPlane.GetAPIServer().Configure().Set("advertise-address", "127.0.0.1")
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, env.Stop()) })
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, mcell.AddToScheme(scheme))
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	cell := evidenceFixture("c1")
	require.NoError(t, c.Create(context.Background(), cell))
	checkEvidenceCAS(t, c)
}
