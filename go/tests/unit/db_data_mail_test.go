package unit_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/data"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/mail"
	"github.com/TheGoodDevil00/argus-forge/go/testutil"
)

func TestDataPipelineBatchingPartitioningAndCheckpoints(t *testing.T) {
	ranges, err := data.PartitionIntRange(0, 10, 3)
	if err != nil || len(ranges) != 3 || ranges[0].Size() != 4 || ranges[1].Size() != 3 || ranges[2].Size() != 3 {
		t.Fatalf("PartitionIntRange unexpected: %#v, %v", ranges, err)
	}
	p1, _ := data.HashPartition("tenant-42", 8)
	p2, _ := data.HashPartition("tenant-42", 8)
	if p1 != p2 || p1 < 0 || p1 >= 8 {
		t.Fatalf("HashPartition non-deterministic: %d vs %d", p1, p2)
	}

	pb, _ := data.NewPipelineBuilder(8)
	_, _ = pb.Map("double", 2, func(_ context.Context, v any) (any, error) {
		return v.(int) * 2, nil
	})
	src := make(chan any, 5)
	for i := 1; i <= 5; i++ {
		src <- i
	}
	close(src)

	out, err := pb.Run(context.Background(), src, nil)
	if err != nil || len(out) != 5 {
		t.Fatalf("PipelineBuilder.Run failed: out=%v err=%v", out, err)
	}

	cpStore := data.NewInMemoryCheckpointStore(testutil.NewFakeClock(0, false))
	if _, err := cpStore.Save(context.Background(), "job1", map[string]any{"cursor": 50}); err != nil {
		t.Fatalf("Checkpoint Save: %v", err)
	}
	loaded, err := cpStore.Load(context.Background(), "job1")
	if err != nil || loaded == nil {
		t.Fatalf("Checkpoint Load: %v %v", loaded, err)
	}
}

func TestMailBuilderTemplatesSuppressionAndSender(t *testing.T) {
	_, err := mail.NewEmailAddress("bad\r\n@example.com", nil)
	if !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError on CRLF email, got %v", err)
	}

	renderer, err := mail.NewTemplateRenderer("", map[string]string{
		"welcome.subject.j2": "Welcome {{.Name}}",
		"welcome.html.j2":    "<p>Hello <b>{{.Name}}</b></p>",
	})
	if err != nil {
		t.Fatalf("NewTemplateRenderer: %v", err)
	}
	rendered, err := renderer.Render("welcome", map[string]any{"Name": "<Alice>"})
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	if rendered.Subject != "Welcome <Alice>" {
		t.Fatalf("unexpected subject: %q", rendered.Subject)
	}
	if rendered.HTMLBody == nil || !strings.Contains(*rendered.HTMLBody, "&lt;Alice&gt;") {
		t.Fatalf("expected autoescaped HTML body, got %v", rendered.HTMLBody)
	}
	if !strings.Contains(rendered.TextBody, "Hello <Alice>") {
		t.Fatalf("unexpected plain-text fallback: %q", rendered.TextBody)
	}

	from, _ := mail.NewEmailAddress("noreply@argus.local", nil)
	to1, _ := mail.NewEmailAddress("suppressed@example.com", nil)
	to2, _ := mail.NewEmailAddress("active@example.com", nil)
	txt := "Hello"
	msg := mail.EmailMessageData{
		Sender:   from,
		To:       []mail.EmailAddress{to1, to2},
		Subject:  "Test",
		TextBody: &txt,
	}

	transport := testutil.NewFakeMailTransport()
	supp := mail.NewInMemorySuppressionStore(nil)
	_ = supp.Suppress(context.Background(), "suppressed@example.com", mail.ReasonManual, nil)
	metrics := testutil.NewFakeMetrics()
	sender, err := mail.NewMailSender(transport, mail.MailSenderConfig{
		SuppressionStore: supp,
		Metrics:          metrics,
	})
	if err != nil {
		t.Fatalf("NewMailSender: %v", err)
	}
	res, err := sender.Send(context.Background(), msg)
	if err != nil || !res.Sent || len(res.SuppressedRecipients) != 1 || len(transport.SentMessages) != 1 {
		t.Fatalf("MailSender.Send unexpected: res=%#v err=%v", res, err)
	}
	if len(transport.SentMessages[0].To) != 1 || transport.SentMessages[0].To[0].Address != "active@example.com" {
		t.Fatalf("expected only active recipient sent")
	}

	// Verify DB settings & advisory lock ID determinism
	lock1, _ := db.AdvisoryLockID("argus:alembic:migrations")
	lock2, _ := db.AdvisoryLockID("argus:alembic:migrations")
	if lock1 != lock2 {
		t.Fatalf("AdvisoryLockID non-deterministic")
	}
}

func TestGoStrictZeroValueValidationAndPipelineAbort(t *testing.T) {
	badDB := db.DefaultDatabaseSettings(core.NewSecretStr("postgresql://u:p@localhost:5432/db"))
	badDB.PoolSize = 0
	if err := badDB.Validate(); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError for PoolSize=0, got %v", err)
	}
	badDB2 := db.DefaultDatabaseSettings(core.NewSecretStr("postgresql://u:p@localhost:5432/db"))
	badDB2.PoolTimeoutSeconds = 0
	if err := badDB2.Validate(); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError for PoolTimeoutSeconds=0, got %v", err)
	}

	badSMTP := mail.DefaultSmtpSettings("localhost", 587)
	badSMTP.TimeoutSeconds = 0
	if err := badSMTP.Validate(); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError for SMTP TimeoutSeconds=0, got %v", err)
	}
	badSMTP2 := mail.DefaultSmtpSettings("localhost", 0)
	badSMTP2.Port = 0
	if err := badSMTP2.Validate(); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError for SMTP Port=0, got %v", err)
	}

	if _, err := data.NewPipelineBuilder(0); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError for NewPipelineBuilder(0), got %v", err)
	}

	// PipelineBuilder must abort blocked producer immediately when a downstream stage errors.
	pb, err := data.NewPipelineBuilder(1)
	if err != nil {
		t.Fatalf("NewPipelineBuilder: %v", err)
	}
	_, _ = pb.Map("pass", 1, func(_ context.Context, v any) (any, error) { return v, nil })
	_, _ = pb.Map("fail", 1, func(_ context.Context, _ any) (any, error) {
		return nil, core.ExternalDependencyError("stage 2 failed", nil, nil, nil)
	})

	src := make(chan any)
	stopSrc := make(chan struct{})
	defer close(stopSrc)
	go func() {
		for i := 0; ; i++ {
			select {
			case src <- i:
			case <-stopSrc:
				return
			}
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, runErr := pb.Run(context.Background(), src, nil)
		done <- runErr
	}()
	select {
	case runErr := <-done:
		if runErr == nil || !core.HasCode(runErr, core.CodeExternalDependency) {
			t.Fatalf("expected ExternalDependency error, got %v", runErr)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("PipelineBuilder.Run deadlocked on stage error")
	}
}

func TestReadWriteRouterAZLocality(t *testing.T) {
	dsn := core.NewSecretStr("postgresql://argus:argus@localhost:5432/argus_forge")
	primary, err := db.NewDatabaseEngine(db.DefaultDatabaseSettings(dsn), "primary", nil, nil, nil)
	if err != nil {
		t.Fatalf("NewDatabaseEngine primary: %v", err)
	}
	repAEng, _ := db.NewDatabaseEngine(db.DefaultDatabaseSettings(dsn), "rep-a", nil, nil, nil)
	repBEng, _ := db.NewDatabaseEngine(db.DefaultDatabaseSettings(dsn), "rep-b", nil, nil, nil)

	replicas := []*db.ReplicaEndpoint{
		{Name: "rep-a", Engine: repAEng, Weight: 1, Healthy: true, AvailabilityZone: "ap-south-1a"},
		{Name: "rep-b", Engine: repBEng, Weight: 3, Healthy: true, AvailabilityZone: "ap-south-1b"},
	}
	router, err := db.NewReadWriteRouter(primary, replicas, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewReadWriteRouter: %v", err)
	}
	router.SetLocalAvailabilityZone("ap-south-1a")

	for range 5 {
		name, _ := router.SelectReadEngine("")
		if name != "rep-a" {
			t.Fatalf("expected local AZ replica rep-a, got %s", name)
		}
	}

	// Mark local replica unhealthy via ProbeReplicas (not started, so ping fails) or lag/health check?
	// Construct a second router with rep-a unhealthy to test remote failover, and both unhealthy for primary fallback.
	replicasRemoteOnly := []*db.ReplicaEndpoint{
		{Name: "rep-a", Engine: repAEng, Weight: 1, Healthy: false, AvailabilityZone: "ap-south-1a"},
		{Name: "rep-b", Engine: repBEng, Weight: 1, Healthy: true, AvailabilityZone: "ap-south-1b"},
	}
	routerRemote, _ := db.NewReadWriteRouter(primary, replicasRemoteOnly, nil, nil, nil, nil, nil)
	routerRemote.SetLocalAvailabilityZone("ap-south-1a")
	if name, _ := routerRemote.SelectReadEngine(""); name != "rep-b" {
		t.Fatalf("expected remote AZ failover rep-b, got %s", name)
	}

	replicasNone := []*db.ReplicaEndpoint{
		{Name: "rep-a", Engine: repAEng, Weight: 1, Healthy: false, AvailabilityZone: "ap-south-1a"},
		{Name: "rep-b", Engine: repBEng, Weight: 1, Healthy: false, AvailabilityZone: "ap-south-1b"},
	}
	routerFallback, _ := db.NewReadWriteRouter(primary, replicasNone, nil, nil, nil, nil, nil)
	routerFallback.SetLocalAvailabilityZone("ap-south-1a")
	if name, _ := routerFallback.SelectReadEngine(""); name != "primary" {
		t.Fatalf("expected primary fallback, got %s", name)
	}
}

func TestOutboxRelayConfigValidationAndCleanupSentArgs(t *testing.T) {
	dsn := core.NewSecretStr("postgresql://argus:argus@localhost:5432/argus_forge")
	eng, err := db.NewDatabaseEngine(db.DefaultDatabaseSettings(dsn), "pg", nil, nil, nil)
	if err != nil {
		t.Fatalf("NewDatabaseEngine: %v", err)
	}
	if _, err := db.NewOutboxRelay(eng, db.OutboxRelayConfig{
		PollIntervalSeconds:    1.0,
		MaxPollIntervalSeconds: 0.5,
	}); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError when MaxPollIntervalSeconds < PollIntervalSeconds, got %v", err)
	}

	relay, err := db.NewOutboxRelay(eng, db.OutboxRelayConfig{
		PollIntervalSeconds:    0.1,
		MaxPollIntervalSeconds: 2.0,
	})
	if err != nil {
		t.Fatalf("NewOutboxRelay: %v", err)
	}
	if _, err := relay.CleanupSent(context.Background(), -1.0, 100); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError for negative olderThanSeconds, got %v", err)
	}
	if _, err := relay.CleanupSent(context.Background(), 60.0, 0); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError for batchSize=0, got %v", err)
	}
}

func TestMailAttachmentStorageURIOffload(t *testing.T) {
	from, _ := mail.NewEmailAddress("noreply@argus.local", nil)
	to, _ := mail.NewEmailAddress("user@example.com", nil)
	body := "See attached"
	uri := "s3://argus-bucket/doc.pdf"
	msg := mail.EmailMessageData{
		Sender:   from,
		To:       []mail.EmailAddress{to},
		Subject:  "Doc",
		TextBody: &body,
		Attachments: []mail.Attachment{
			{Filename: "doc.pdf", ContentType: "application/pdf", StorageURI: &uri},
		},
	}
	if err := msg.Validate(); err != nil {
		t.Fatalf("msg.Validate failed: %v", err)
	}

	transport := testutil.NewFakeMailTransport()
	sender, err := mail.NewMailSender(transport, mail.MailSenderConfig{})
	if err != nil {
		t.Fatalf("NewMailSender: %v", err)
	}
	queue := mail.NewMailDeliveryQueue(nil, sender, "")
	queue.AttachmentResolver = func(_ context.Context, gotURI string) ([]byte, error) {
		if gotURI != uri {
			t.Fatalf("unexpected URI %q", gotURI)
		}
		return []byte("%PDF-mock"), nil
	}

	payload := `{"sender":{"address":"noreply@argus.local"},"to":[{"address":"user@example.com"}],"subject":"Doc","text_body":"See attached","attachments":[{"filename":"doc.pdf","content_type":"application/pdf","inline":false,"storage_uri":"s3://argus-bucket/doc.pdf"}]}`
	res, err := queue.HandleOutboxEvent(context.Background(), db.OutboxEvent{
		ID:          1,
		Topic:       mail.EmailOutboxTopic,
		PayloadJSON: payload,
	})
	if err != nil || !res.Sent || len(transport.SentMessages) != 1 {
		t.Fatalf("HandleOutboxEvent failed: res=%#v err=%v", res, err)
	}
	if string(transport.SentMessages[0].Attachments[0].Content) != "%PDF-mock" {
		t.Fatalf("expected resolved attachment bytes, got %q", string(transport.SentMessages[0].Attachments[0].Content))
	}
}

func TestCanonicalRequestHashSKUParity(t *testing.T) {
	samples := []string{
		"plan-0",
		"THS-1001",
		`sku with "quotes" and \backslashes\`,
		`<script>alert('xss') & "more"</script>`,
		"café-espresso-☕-🚀",
		"line1\nline2\ttab",
	}
	for _, sku := range samples {
		fast := db.CanonicalRequestHashSKU(sku)
		viaGeneric, err := db.CanonicalRequestHash(map[string]any{"sku": sku})
		if err != nil {
			t.Fatalf("CanonicalRequestHash failed for %q: %v", sku, err)
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(map[string]any{"sku": sku}); err != nil {
			t.Fatalf("json encode failed: %v", err)
		}
		sum := sha256.Sum256(bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}))
		refHex := hex.EncodeToString(sum[:])
		if fast != refHex || viaGeneric != refHex {
			t.Fatalf("hash mismatch for %q: fast=%s generic=%s ref=%s", sku, fast, viaGeneric, refHex)
		}
	}
}
