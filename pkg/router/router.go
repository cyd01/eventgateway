package router

import (
	"strings"

	"github.com/cyd01/eventgateway/pkg/core"
)

type Rule struct {
	Name    string   `yaml:"name"`
	From    string   `yaml:"from"`
	Topic   string   `yaml:"topic"`
	To      []string `yaml:"to"`
	Enabled bool     `yaml:"enabled"`
}
type Router struct{ Rules []Rule }

func (r *Router) Destinations(e core.Event, ingress string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, rule := range r.Rules {
		if !rule.Enabled {
			continue
		}
		if rule.From != "" && rule.From != ingress {
			continue
		}
		if rule.Topic != "" && !match(rule.Topic, e.Topic) {
			continue
		}
		for _, name := range rule.To {
			if name != ingress && !seen[name] {
				seen[name] = true
				out = append(out, name)
			}
		}
	}
	return out
}
func match(pattern, topic string) bool {
	sep := "."
	if strings.Contains(pattern, "/") || strings.Contains(topic, "/") {
		sep = "/"
	}
	p, t := strings.Split(pattern, sep), strings.Split(topic, sep)
	for i := 0; i < len(p); i++ {
		if p[i] == ">" || p[i] == "#" {
			return true
		}
		if i >= len(t) {
			return false
		}
		if p[i] != "*" && p[i] != "+" && p[i] != t[i] {
			return false
		}
	}
	return len(p) == len(t)
}
