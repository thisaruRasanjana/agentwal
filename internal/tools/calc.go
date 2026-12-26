package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

type calcTool struct{}

// NewCalcTool returns the built-in pure arithmetic calculator tool.
func NewCalcTool() Tool { return calcTool{} }

func (calcTool) Spec() Spec {
	return Spec{
		Name:        "calc",
		Description: "Evaluate a basic arithmetic expression (+, -, *, /, %, parentheses).",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"expr":{"type":"string"}},"required":["expr"]}`),
		EffectClass: events.EffectPure,
	}
}

func (calcTool) Execute(_ context.Context, call Call) (Result, error) {
	var args struct {
		Expr string `json:"expr"`
	}
	if err := json.Unmarshal(call.Args, &args); err != nil {
		return errorResult(fmt.Sprintf("invalid calc args: %v", err)), nil
	}
	val, err := evalExpr(args.Expr)
	if err != nil {
		return errorResult(err.Error()), nil
	}
	out, err := json.Marshal(map[string]string{"value": strconv.FormatFloat(val, 'f', -1, 64)})
	if err != nil {
		return Result{}, err
	}
	return Result{Content: out}, nil
}

type exprParser struct {
	s   string
	pos int
}

func evalExpr(s string) (float64, error) {
	p := &exprParser{s: s}
	v, err := p.parseAddSub()
	if err != nil {
		return 0, err
	}
	p.skipWS()
	if p.pos != len(p.s) {
		return 0, fmt.Errorf("unexpected token at %d: %q", p.pos, p.s[p.pos:])
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("result is not finite")
	}
	return v, nil
}

func (p *exprParser) skipWS() {
	for p.pos < len(p.s) && unicode.IsSpace(rune(p.s[p.pos])) {
		p.pos++
	}
}

func (p *exprParser) parseAddSub() (float64, error) {
	left, err := p.parseMulDiv()
	if err != nil {
		return 0, err
	}
	for {
		p.skipWS()
		if p.pos >= len(p.s) {
			return left, nil
		}
		op := p.s[p.pos]
		if op != '+' && op != '-' {
			return left, nil
		}
		p.pos++
		right, err := p.parseMulDiv()
		if err != nil {
			return 0, err
		}
		if op == '+' {
			left += right
		} else {
			left -= right
		}
	}
}

func (p *exprParser) parseMulDiv() (float64, error) {
	left, err := p.parseUnary()
	if err != nil {
		return 0, err
	}
	for {
		p.skipWS()
		if p.pos >= len(p.s) {
			return left, nil
		}
		op := p.s[p.pos]
		if op != '*' && op != '/' && op != '%' {
			return left, nil
		}
		p.pos++
		right, err := p.parseUnary()
		if err != nil {
			return 0, err
		}
		switch op {
		case '*':
			left *= right
		case '/':
			if right == 0 {
				return 0, errors.New("division by zero")
			}
			left /= right
		case '%':
			if right == 0 {
				return 0, errors.New("modulo by zero")
			}
			left = math.Mod(left, right)
		}
	}
}

func (p *exprParser) parseUnary() (float64, error) {
	p.skipWS()
	if p.pos >= len(p.s) {
		return 0, errors.New("unexpected end of expression")
	}
	switch p.s[p.pos] {
	case '+':
		p.pos++
		return p.parseUnary()
	case '-':
		p.pos++
		v, err := p.parseUnary()
		return -v, err
	default:
		return p.parsePrimary()
	}
}

func (p *exprParser) parsePrimary() (float64, error) {
	p.skipWS()
	if p.pos >= len(p.s) {
		return 0, errors.New("unexpected end of expression")
	}
	if p.s[p.pos] == '(' {
		p.pos++
		v, err := p.parseAddSub()
		if err != nil {
			return 0, err
		}
		p.skipWS()
		if p.pos >= len(p.s) || p.s[p.pos] != ')' {
			return 0, errors.New("missing closing parenthesis")
		}
		p.pos++
		return v, nil
	}
	start := p.pos
	dotSeen := false
	for p.pos < len(p.s) {
		c := p.s[p.pos]
		if c >= '0' && c <= '9' {
			p.pos++
			continue
		}
		if c == '.' && !dotSeen {
			dotSeen = true
			p.pos++
			continue
		}
		break
	}
	tok := p.s[start:p.pos]
	if tok == "" || tok == "." {
		return 0, fmt.Errorf("expected number at %d: %q", start, strings.TrimSpace(p.s[start:]))
	}
	return strconv.ParseFloat(tok, 64)
}
