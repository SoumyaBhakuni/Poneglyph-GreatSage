package app

import "testing"

func TestEventBindingsUsePoneglyphV1RoutingKeys(t *testing.T) {
	transport := &RabbitMQTransport{
		cfg: RabbitMQConfig{
			JobsQueue:        "great-sage.jobs.v1",
			ResultRoutingKey: "poneglyph.results.v1",
		},
	}

	got := transport.eventBindings()

	want := map[string]bool{
		"great-sage.jobs.v1|processing.job_requested":              true,
		"great-sage.jobs.v1|processing.job_retry_requested":        true,
		"great-sage.jobs.v1|processing.job_manual_retry_requested": true,
		"great-sage.jobs.v1|processing.job.retry.ready":            true,
		"poneglyph.results.v1|poneglyph.results.v1":                true,
		"poneglyph.feedback.v1|correction.feedback":                true,
		"poneglyph.feedback.v1|feedback.revoked":                   true,
	}

	if len(got) != len(want) {
		t.Fatalf("got %d bindings, want %d", len(got), len(want))
	}

	for _, binding := range got {
		key := binding.queue + "|" + binding.key

		if !want[key] {
			t.Errorf("unexpected binding %q", key)
		}

		delete(want, key)
	}

	for missing := range want {
		t.Errorf("missing binding %q", missing)
	}
}
