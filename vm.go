package ivm

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/evanw/esbuild/pkg/api"
	"github.com/hajimehoshi/ekuma"
)

// bundle is the db-ivm runtime, built by js/build.mjs.
//
//go:embed bundle/ivm.js
var bundle string

// The bundle is parsed once per process and bound to each engine's VM.
var unboundBundle = sync.OnceValues(func() (*ekuma.UnboundScript, error) {
	return ekuma.ParseUnboundScript(context.Background(), "ivm:runtime.js", bundle)
})

// vmHost is one ekuma VM with the runtime loaded. It is used from the engine goroutine only.
type vmHost struct {
	vm     *ekuma.VM
	api    ekuma.Value
	ivmMod *ekuma.Module
	logger *slog.Logger
	// load is the module loading in progress (set during registration only); with it nil,
	// imports fail, so views cannot import at run time.
	load *moduleLoad
}

func newVMHost(ctx context.Context, logger *slog.Logger) (*vmHost, error) {
	u, err := unboundBundle()
	if err != nil {
		return nil, fmt.Errorf("ivm: parse runtime: %w", err)
	}
	h := &vmHost{vm: new(ekuma.VM), logger: logger}
	// Views must be deterministic: a frozen clock and a fixed seed keep accidental uses of
	// Date.now() or Math.random() reproducible across rebuilds.
	h.vm.SetClock(func() time.Time { return time.Unix(0, 0) })
	h.vm.SetRandomSource(rand.NewPCG(1, 2))
	host := map[string]any{
		"log": h.vm.FuncOf("log", safeFunc(func(_ context.Context, _ ekuma.Value, args []ekuma.Value) (any, error) {
			var lvl slog.Level
			if len(args) < 2 {
				return nil, nil
			}
			switch args[0].String() {
			case "debug":
				lvl = slog.LevelDebug
			case "warn":
				lvl = slog.LevelWarn
			case "error":
				lvl = slog.LevelError
			}
			h.logger.Log(context.Background(), lvl, args[1].String(), "source", "view")
			return nil, nil
		})),
	}
	if err := h.vm.Global().Set(ctx, "__ivmHost", host); err != nil {
		return nil, err
	}
	if _, err := h.vm.BindScript(u).Evaluate(ctx); err != nil {
		return nil, fmt.Errorf("ivm: load runtime: %w", err)
	}
	if h.api, err = h.vm.Global().Get(ctx, "__ivm"); err != nil {
		return nil, err
	}
	// The "ivm" module re-exports the runtime's operators.
	namesJSON, err := h.call(ctx, "exportNames")
	if err != nil {
		return nil, err
	}
	var names []string
	if err := json.Unmarshal([]byte(namesJSON), &names); err != nil {
		return nil, err
	}
	exportsObj, err := h.api.Get(ctx, "exports")
	if err != nil {
		return nil, err
	}
	exports := make(map[string]ekuma.Value, len(names))
	for _, n := range names {
		if exports[n], err = exportsObj.Get(ctx, n); err != nil {
			return nil, err
		}
	}
	h.ivmMod = h.vm.NewSyntheticModule("ivm", exports)
	h.vm.SetModuleLoader(h.loadModule)
	return h, nil
}

// safeFunc turns a panic in a host function into a JavaScript exception: a Go panic would
// otherwise unwind through JavaScript, past its try/catch.
func safeFunc(f ekuma.Func) ekuma.Func {
	return func(ctx context.Context, this ekuma.Value, args []ekuma.Value) (res any, err error) {
		defer func() {
			if r := recover(); r != nil {
				res, err = nil, fmt.Errorf("ivm host panic: %v", r)
			}
		}()
		return f(ctx, this, args)
	}
}

// call invokes a runtime method and returns its string result. Panics become errors.
func (h *vmHost) call(ctx context.Context, method string, args ...any) (res string, err error) {
	defer func() {
		if r := recover(); r != nil {
			res, err = "", fmt.Errorf("ivm: panic in %s: %v", method, r)
		}
	}()
	v, err := h.api.Call(ctx, method, args...)
	if err != nil {
		return "", err
	}
	if v.IsUndefined() || v.IsNull() {
		return "", nil
	}
	return v.String(), nil
}

// describe returns the stack or message of a JavaScript error, or err's text.
func describe(ctx context.Context, err error) string {
	var se *ekuma.ScriptError
	if errors.As(err, &se) {
		v := se.Value
		if v.Type() == ekuma.TypeObject {
			if s, gerr := v.Get(ctx, "stack"); gerr == nil && s.Type() == ekuma.TypeString && s.String() != "" {
				return s.String()
			}
		}
		return se.Error()
	}
	return err.Error()
}

// ---- module loading ----

// moduleLoad is one registration's module graph: the files it may load and the modules made.
type moduleLoad struct {
	id    string
	root  fs.FS             // where missing files are read from; nil when replaying a record
	files map[string]string // path -> source as registered (before transpiling)
	ts    map[string]bool   // paths to transpile
	mods  map[string]*ekuma.Module
	paths map[*ekuma.Module]string
	err   *ModuleError // the first loader error, with its phase
}

func newModuleLoad(id string, root fs.FS) *moduleLoad {
	return &moduleLoad{id: id, root: root, files: map[string]string{}, ts: map[string]bool{},
		mods: map[string]*ekuma.Module{}, paths: map[*ekuma.Module]string{}}
}

func isTSPath(p string) bool { return strings.HasSuffix(p, ".ts") || strings.HasSuffix(p, ".mts") }

// file returns the source of p, reading it from the root on first use.
func (l *moduleLoad) file(p string) (string, bool, error) {
	if src, ok := l.files[p]; ok {
		return src, true, nil
	}
	if l.root == nil {
		return "", false, nil
	}
	b, err := fs.ReadFile(l.root, p)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	l.files[p] = string(b)
	return string(b), true, nil
}

// module parses (once) the module at p, which must exist in the load.
func (h *vmHost) module(ctx context.Context, l *moduleLoad, p string) (*ekuma.Module, error) {
	if m := l.mods[p]; m != nil {
		return m, nil
	}
	src, ok, err := l.file(p)
	if err != nil {
		return nil, l.fail("load", fmt.Sprintf("read %s: %v", p, err), err)
	}
	if !ok {
		return nil, l.fail("load", fmt.Sprintf("file %s not found", p), nil)
	}
	name := l.id + ":" + p
	var m *ekuma.Module
	if strings.HasSuffix(p, ".json") {
		m, err = h.vm.ParseJSONModule(ctx, name, src)
	} else {
		if l.ts[p] || isTSPath(p) {
			l.ts[p] = true
			if src, err = transpileTS(p, src); err != nil {
				return nil, l.fail("transpile", err.Error(), err)
			}
		}
		m, err = h.vm.ParseModule(ctx, name, src)
	}
	if err != nil {
		var se *ekuma.SyntaxError
		if errors.As(err, &se) {
			return nil, l.fail("parse", fmt.Sprintf("%s:%d:%d: %s", p, se.Line, se.Column, se.Message), err)
		}
		return nil, l.fail("parse", err.Error(), err)
	}
	l.mods[p] = m
	l.paths[m] = p
	return m, nil
}

func (l *moduleLoad) fail(phase, msg string, err error) *ModuleError {
	me := &ModuleError{Module: l.id, Phase: phase, Message: msg, Err: err}
	if l.err == nil {
		l.err = me
	}
	return me
}

// loadModule is the VM's module loader: "ivm", relative files under the views root, and JSON.
func (h *vmHost) loadModule(ctx context.Context, req ekuma.ModuleRequest) (*ekuma.Module, error) {
	l := h.load
	if req.Specifier == "ivm" {
		return h.ivmMod, nil
	}
	if l == nil {
		return nil, fmt.Errorf("import %q: views cannot import after registration", req.Specifier)
	}
	if !strings.HasPrefix(req.Specifier, "./") && !strings.HasPrefix(req.Specifier, "../") {
		return nil, l.fail("load", fmt.Sprintf("import %q: views may import only \"ivm\", relative files and JSON", req.Specifier), nil)
	}
	from := ""
	if req.Referrer != nil {
		from = l.paths[req.Referrer]
	}
	p := path.Join(path.Dir(from), req.Specifier)
	if p == ".." || strings.HasPrefix(p, "../") {
		return nil, l.fail("load", fmt.Sprintf("import %q from %s leaves the views root", req.Specifier, from), nil)
	}
	if t := req.Attributes["type"]; t != "" && t != "json" {
		return nil, l.fail("load", fmt.Sprintf("import %q: unsupported import type %q", req.Specifier, t), nil)
	}
	// Extensionless imports find .ts or .js files, as TypeScript and bundlers do.
	cands := []string{p}
	if path.Ext(p) == "" {
		cands = append(cands, p+".ts", p+".js", p+"/index.ts", p+"/index.js")
	} else if strings.HasSuffix(p, ".js") {
		cands = append(cands, strings.TrimSuffix(p, ".js")+".ts") // TypeScript's .js-for-.ts convention
	}
	for _, c := range cands {
		if _, ok, err := l.file(c); err != nil {
			return nil, l.fail("load", fmt.Sprintf("read %s: %v", c, err), err)
		} else if ok {
			return h.module(ctx, l, c)
		}
	}
	return nil, l.fail("load", fmt.Sprintf("import %q from %s: file %s not found", req.Specifier, displayPath(from), p), nil)
}

func displayPath(p string) string {
	if p == "" {
		return "the module"
	}
	return p
}

// transpileTS strips TypeScript types with esbuild, in process.
func transpileTS(name, src string) (string, error) {
	res := api.Transform(src, api.TransformOptions{
		Loader:     api.LoaderTS,
		Format:     api.FormatESModule,
		Target:     api.ESNext,
		Sourcefile: name,
	})
	if len(res.Errors) > 0 {
		msgs := make([]string, len(res.Errors))
		for i, e := range res.Errors {
			if e.Location != nil {
				msgs[i] = fmt.Sprintf("%s:%d:%d: %s", e.Location.File, e.Location.Line, e.Location.Column+1, e.Text)
			} else {
				msgs[i] = e.Text
			}
		}
		return "", errors.New(strings.Join(msgs, "; "))
	}
	return string(res.Code), nil
}
