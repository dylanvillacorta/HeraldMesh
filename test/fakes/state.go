package main

import (
	"sort"
	"sync"
	"time"
)

// BehaviorMode define el comportamiento simulado de un canal falso.
const (
	ModeOK           = "ok"
	ModeUnauthorized = "unauthorized"
	ModeNotFound     = "not_found"
	ModeRateLimited  = "rate_limited"
	ModeServerError  = "server_error"
	ModeHang         = "hang"
	ModeRefuse       = "refuse"
)

// ValidModes enumera los modos soportados por la API de control.
var ValidModes = map[string]bool{
	ModeOK:           true,
	ModeUnauthorized: true,
	ModeNotFound:     true,
	ModeRateLimited:  true,
	ModeServerError:  true,
	ModeHang:         true,
	ModeRefuse:       true,
}

// BehaviorRule controla la respuesta de un canal para una credencial dada.
type BehaviorRule struct {
	Channel    string `json:"channel"`
	Credential string `json:"credential"`
	Mode       string `json:"mode"`
	RetryAfter int    `json:"retry_after,omitempty"`
	SMTPCode   int    `json:"smtp_code,omitempty"`
	Remaining  int    `json:"count,omitempty"`
}

// RecordedMessage almacena un mensaje recibido por Telegram o SMTP.
type RecordedMessage struct {
	ID         int64     `json:"id"`
	ReceivedAt time.Time `json:"received_at"`
	Channel    string    `json:"channel"`
	Credential string    `json:"credential"`
	Target     string    `json:"target"`
	Targets    []string  `json:"targets,omitempty"`
	From       string    `json:"from,omitempty"`
	ThreadID   int64     `json:"thread_id,omitempty"`
	Subject    string    `json:"subject,omitempty"`
	Text       string    `json:"text"`
	Security   string    `json:"security,omitempty"`
	ParseMode  string    `json:"parse_mode,omitempty"`
}

type ruleKey struct {
	channel    string
	credential string
}

type fakeState struct {
	mu        sync.Mutex
	nextID    int64
	messages  []RecordedMessage
	rules     map[ruleKey]BehaviorRule
	hangWait  time.Duration
	stopCh    chan struct{}
	closeOnce sync.Once
}

func newFakeState(hangWait time.Duration) *fakeState {
	if hangWait <= 0 {
		hangWait = 60 * time.Second
	}
	return &fakeState{
		rules:    make(map[ruleKey]BehaviorRule),
		hangWait: hangWait,
		stopCh:   make(chan struct{}),
	}
}

func (s *fakeState) close() {
	s.closeOnce.Do(func() { close(s.stopCh) })
}

func normalizeChannel(ch string) string {
	switch ch {
	case "email":
		return "smtp"
	case "":
		return "*"
	default:
		return ch
	}
}

func (s *fakeState) setRule(r BehaviorRule) BehaviorRule {
	s.mu.Lock()
	defer s.mu.Unlock()
	r.Channel = normalizeChannel(r.Channel)
	if r.Credential == "" {
		r.Credential = "*"
	}
	s.rules[ruleKey{channel: r.Channel, credential: r.Credential}] = r
	return r
}

func (s *fakeState) clearRules() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules = make(map[ruleKey]BehaviorRule)
}

func (s *fakeState) listRules() []BehaviorRule {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]BehaviorRule, 0, len(s.rules))
	for _, r := range s.rules {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Channel != out[j].Channel {
			return out[i].Channel < out[j].Channel
		}
		return out[i].Credential < out[j].Credential
	})
	return out
}

// resolveRule busca la regla más específica para el canal y cualquiera de las credenciales indicadas.
func (s *fakeState) resolveRule(channel string, credentials ...string) BehaviorRule {
	return s.lookupRule(channel, true, credentials...)
}

// peekRule consulta la regla más específica sin consumir su contador Remaining.
func (s *fakeState) peekRule(channel string, credentials ...string) BehaviorRule {
	return s.lookupRule(channel, false, credentials...)
}

func (s *fakeState) lookupRule(channel string, consume bool, credentials ...string) BehaviorRule {
	s.mu.Lock()
	defer s.mu.Unlock()

	ch := normalizeChannel(channel)
	candidates := make([]ruleKey, 0, len(credentials)*2+4)
	for _, c := range credentials {
		if c != "" {
			candidates = append(candidates, ruleKey{channel: ch, credential: c})
		}
	}
	candidates = append(candidates, ruleKey{channel: ch, credential: "*"})
	for _, c := range credentials {
		if c != "" {
			candidates = append(candidates, ruleKey{channel: "*", credential: c})
		}
	}
	candidates = append(candidates, ruleKey{channel: "*", credential: "*"})

	for _, k := range candidates {
		r, ok := s.rules[k]
		if !ok {
			continue
		}
		if consume && r.Remaining > 0 {
			r.Remaining--
			if r.Remaining == 0 {
				delete(s.rules, k)
			} else {
				s.rules[k] = r
			}
		}
		return r
	}
	return BehaviorRule{Channel: ch, Credential: "*", Mode: ModeOK}
}

func (s *fakeState) record(msg RecordedMessage) RecordedMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	msg.ID = s.nextID
	if msg.ReceivedAt.IsZero() {
		msg.ReceivedAt = time.Now().UTC()
	}
	s.messages = append(s.messages, msg)
	return msg
}

func (s *fakeState) listMessages(channel, credential, target string) []RecordedMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := ""
	if channel != "" {
		ch = normalizeChannel(channel)
	}
	out := make([]RecordedMessage, 0, len(s.messages))
	for _, m := range s.messages {
		if ch != "" && m.Channel != ch {
			continue
		}
		if credential != "" && m.Credential != credential {
			continue
		}
		if target != "" && m.Target != target {
			matched := false
			for _, t := range m.Targets {
				if t == target {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		out = append(out, m)
	}
	return out
}

func (s *fakeState) clearMessages() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = nil
}
