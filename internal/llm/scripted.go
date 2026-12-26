package llm

import (
	"context"
	"errors"
	"sync"
)

// ErrScriptExhausted is returned when ScriptedProvider has no remaining responses.
var ErrScriptExhausted = errors.New("llm: scripted provider exhausted")

// ScriptedProvider returns pre-programmed responses sequentially for tests and demos.
type ScriptedProvider struct {
	mu        sync.Mutex
	responses []Response
	requests  []Request
	idx       int
}

// NewScriptedProvider creates a ScriptedProvider yielding responses in order.
func NewScriptedProvider(responses ...Response) *ScriptedProvider {
	cp := make([]Response, len(responses))
	copy(cp, responses)
	return &ScriptedProvider{responses: cp}
}

func (p *ScriptedProvider) Complete(_ context.Context, req Request) (Response, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests = append(p.requests, req)
	if p.idx >= len(p.responses) {
		return Response{}, ErrScriptExhausted
	}
	resp := p.responses[p.idx]
	p.idx++
	if resp.Attempts <= 0 {
		resp.Attempts = 1
	}
	return resp, nil
}

// Requests returns a copy of all requests received by the provider.
func (p *ScriptedProvider) Requests() []Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Request, len(p.requests))
	copy(out, p.requests)
	return out
}

// FuncProvider adapts a function to the Provider interface (useful for tests).
type FuncProvider struct {
	fn func(ctx context.Context, req Request) (Response, error)
}

// NewFuncProvider wraps fn as a Provider.
func NewFuncProvider(fn func(ctx context.Context, req Request) (Response, error)) *FuncProvider {
	return &FuncProvider{fn: fn}
}

func (p *FuncProvider) Complete(ctx context.Context, req Request) (Response, error) {
	return p.fn(ctx, req)
}
