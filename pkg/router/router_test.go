package router

import (
	"reflect"
	"testing"

	"github.com/cyd01/eventgateway/pkg/core"
)

func TestMatchTopicPatterns(t *testing.T) {
	tests := []struct {
		pattern string
		topic   string
		want    bool
	}{
		{"orders.created", "orders.created", true},
		{"orders.*", "orders.created", true},
		{"orders.*", "orders.created.v2", false},
		{"orders.>", "orders.created.v2", true},
		{"sensors/+/temperature", "sensors/kitchen/temperature", true},
		{"sensors/+/temperature", "sensors/kitchen/humidity", false},
		{"#", "anything", true},
	}
	for _, test := range tests {
		t.Run(test.pattern+"/"+test.topic, func(t *testing.T) {
			if got := match(test.pattern, test.topic); got != test.want {
				t.Fatalf("match(%q, %q) = %v, want %v", test.pattern, test.topic, got, test.want)
			}
		})
	}
}

func TestDestinationsFiltersAndDeduplicates(t *testing.T) {
	router := Router{Rules: []Rule{
		{Name: "disabled", Topic: "orders.*", To: []string{"disabled"}},
		{Name: "wrong-ingress", From: "other", Topic: "orders.*", To: []string{"wrong"}, Enabled: true},
		{Name: "first", From: "source", Topic: "orders.*", To: []string{"sink", "source"}, Enabled: true},
		{Name: "second", Topic: "orders.>", To: []string{"sink", "audit"}, Enabled: true},
	}}
	got := router.Destinations(core.Event{Topic: "orders.created"}, "source")
	want := []string{"sink", "audit"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Destinations() = %v, want %v", got, want)
	}
}
