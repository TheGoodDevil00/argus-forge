package unit_test

import (
	"context"
	"strings"
	"testing"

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
