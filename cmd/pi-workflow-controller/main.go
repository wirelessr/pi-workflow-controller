package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/charmbracelet/x/term"

	"pi-workflow-controller/internal/contract"
	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
	"pi-workflow-controller/internal/runtime/shadow"
	"pi-workflow-controller/internal/tui"
	"pi-workflow-controller/internal/workflows"
	"pi-workflow-controller/internal/workflows/codechange"
	"pi-workflow-controller/internal/workflows/triage"
)

func main() {
	opts, err := mainOptions(os.Getenv)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, tui.SafeText(err.Error()))
		os.Exit(2)
	}
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, opts))
}

// modelMapEnv names the model map file, the absolute path of an
// engine.LoadModelMap file.
const modelMapEnv = "PWC_MODEL_MAP"

// mainOptions builds the registered workflows from the environment. A set
// shadow.StrategyEnv must name a valid strategy file for jira-triage roles,
// and a set modelMapEnv a valid model map, or every command fails before it
// runs.
func mainOptions(getenv func(string) string) (cliOptions, error) {
	opts := cliOptions{resources: workflows.Resources(), schemas: workflows.Schemas()}
	if path := getenv(modelMapEnv); path != "" {
		modelMap, err := engine.LoadModelMap(path)
		if err != nil {
			return opts, fmt.Errorf("%s: %w", modelMapEnv, err)
		}
		opts.engine.ModelMap = modelMap
	}
	var configs []triage.Config
	if path := getenv(shadow.StrategyEnv); path != "" {
		strategy, err := shadow.Load(path)
		if err != nil {
			return opts, fmt.Errorf("%s: %w", shadow.StrategyEnv, err)
		}
		pairs := map[string]triage.ArmPair{}
		for role, pair := range strategy.Roles {
			pairs[role] = triage.ArmPair(pair)
		}
		config, err := triage.ApplyRoleModels(triage.DefaultConfig(), pairs, strategy.Arm)
		if err != nil {
			return opts, fmt.Errorf("%s: %w", shadow.StrategyEnv, err)
		}
		configs = append(configs, config)
		opts.strategy = &strategy
	}
	opts.definitions = workflows.Definitions(getenv(triage.SkillsDirEnv), getenv("PWC_PI_CWD"), getenv(codechange.SkillsDirEnv), configs...)
	return opts, nil
}

// Construction-time dependencies, never flags or workflow configuration.
// The external configuration exceptions are listed only in AGENTS.md;
// strategy is one of them, the jira-triage shadow strategy file, which only
// shadow.StrategyEnv enables; engine.ModelMap, which only modelMapEnv
// enables, is the other.
type cliOptions struct {
	definitions []engine.Definition
	resources   []contract.Resource
	schemas     []contract.SchemaDefinition
	engine      engine.Options
	strategy    *shadow.Strategy
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer, opts cliOptions) int {
	// Go otherwise exits immediately on a broken stdout pipe, bypassing cleanup.
	brokenPipe := make(chan os.Signal, 1)
	signal.Notify(brokenPipe, syscall.SIGPIPE)
	defer signal.Stop(brokenPipe)
	fail := func(err error) int {
		_, _ = fmt.Fprintln(stderr, tui.SafeText(err.Error()))
		return 2
	}
	if (len(args) != 1 || args[0] != "list") && (len(args) != 3 || args[0] != "run") {
		return fail(fmt.Errorf("Usage: pi-workflow-controller list | run <workflow> \"Prompt\"")) //nolint:staticcheck // ST1005: Usage capitalization is part of the CLI output contract.
	}
	registry, err := engine.NewRegistry(opts.definitions)
	if err != nil {
		return fail(err)
	}
	schemas, err := contract.NewRegistry(opts.resources, opts.schemas)
	if err != nil {
		return fail(err)
	}
	if args[0] == "list" {
		definitions := registry.Definitions()
		if len(definitions) == 0 {
			_, err = fmt.Fprintln(stdout, "No predefined workflows registered.")
		}
		for _, definition := range definitions {
			if err != nil {
				break
			}
			_, err = fmt.Fprintf(stdout, "%s\t%s\n", tui.SafeText(definition.Name), tui.SafeText(definition.Description))
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, tui.SafeText(err.Error()))
			return 1
		}
		return 0
	}
	definition, err := registry.Lookup(args[1])
	if err != nil {
		return fail(err)
	}
	if opts.strategy != nil && definition.Name != triage.Name {
		return fail(fmt.Errorf("%s applies only to %s, not %s", shadow.StrategyEnv, triage.Name, definition.Name))
	}
	if err = contract.ValidatePrompt(args[2], definition.Policy.MaxPromptBytes); err != nil {
		return fail(err)
	}
	cwd, err := os.Getwd()
	if err != nil {
		return fail(err)
	}

	signals := make(chan os.Signal, 8)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	opts.engine.PiDefaultCWD = os.Getenv("PWC_PI_CWD")
	opts.engine.Schemas = schemas
	opts.engine.ControllerVersion = "M6"
	if opts.engine.PiVersion == "" {
		// Recorded in the run metadata only; the runtime still enforces the supported-version table at every session start.
		opts.engine.PiVersion = "unknown"
		if opts.engine.Runtime == nil {
			probeCtx, cancelProbe := context.WithTimeout(context.Background(), 10*time.Second)
			if v, perr := runtime.ProbeVersion(probeCtx, opts.engine.RuntimeOptions); perr == nil {
				if runtime.IsSupportedPiVersion(v) {
					opts.engine.PiVersion = v
				} else {
					opts.engine.PiVersion = "unsupported"
				}
			}
			cancelProbe()
		}
	}
	// The shadow decorator needs the Pi runtime before engine.New, which
	// would otherwise build it; the run binds Observe and its directory after.
	var bound atomic.Pointer[engine.Run]
	var runDir string
	if opts.strategy != nil {
		ro := opts.engine.RuntimeOptions
		ro.Policy = definition.Policy.Runtime
		ro.Observe = func(ctx context.Context, o runtime.Observation) error {
			r := bound.Load()
			if r == nil {
				return errors.New("runtime observation before the run exists")
			}
			return r.Observe(ctx, o)
		}
		primary, err := runtime.New(ro)
		if err != nil {
			return fail(err)
		}
		ro.Observe = nil
		shadowPi, err := runtime.New(ro)
		if err != nil {
			return fail(err)
		}
		opts.engine.Runtime, err = shadow.New(shadow.Options{Primary: primary, Shadow: shadowPi, Strategy: *opts.strategy, Rewrites: func(shadowDir string) []shadow.Rewrite {
			return []shadow.Rewrite{{From: filepath.Join(runDir, triage.WorkDir), To: filepath.Join(shadowDir, shadow.WorkDir)}}
		}})
		if err != nil {
			return fail(err)
		}
	}
	r, err := engine.New(context.Background(), definition, engine.Input{Prompt: args[2], LaunchCWD: cwd}, opts.engine)
	if err != nil {
		return fail(err)
	}
	runDir = r.Dir()
	bound.Store(r)
	watchDone, watchStopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watchStopped)
		for {
			select {
			case sig := <-signals:
				origin := engine.OriginSignalINT
				if sig == syscall.SIGTERM {
					origin = engine.OriginSignalTERM
				}
				r.Cancel(origin)
			case <-watchDone:
				return
			}
		}
	}()
	defer func() { close(watchDone); <-watchStopped }()

	// Execute and signal forwarding are independent of terminal/pipe speed.
	reports := make(chan engine.Report, 1)
	done := make(chan struct{})
	var report engine.Report
	go func() { report = r.Execute(); reports <- report; close(done) }()
	var displayErr error
	if terminal(stdin) && terminal(stdout) {
		displayErr = terminalDisplay(r, reports, stdin.(*os.File), stdout.(*os.File))
		if displayErr != nil {
			r.Cancel(engine.OriginControllerUser)
		}
		<-done
	} else {
		displayErr = plain(r, done, stdout)
		if displayErr != nil {
			r.Cancel(engine.OriginControllerUser)
		}
		<-done
	}
	// Terminal input has joined and raw mode is restored before the report.
	_, finalErr := io.WriteString(stdout, tui.FormatReport(report, r.Dir()))
	if displayErr != nil {
		_, _ = fmt.Fprintln(stderr, "Display error:", tui.SafeText(displayErr.Error()))
	}
	if finalErr != nil {
		_, _ = fmt.Fprintln(stderr, "Report output error:", tui.SafeText(finalErr.Error()))
		_, _ = io.WriteString(stderr, tui.FormatReport(report, r.Dir()))
	}
	if report.ExitCode == 0 && (displayErr != nil || finalErr != nil) {
		return 1
	}
	return report.ExitCode
}

func terminal(stream any) bool {
	file, ok := stream.(*os.File)
	return ok && term.IsTerminal(file.Fd())
}

func plain(r *engine.Run, done <-chan struct{}, output io.Writer) error {
	if _, err := fmt.Fprintf(output, "Run path: %s\n", tui.SafeText(r.Dir())); err != nil {
		return err
	}
	for {
		if _, err := io.WriteString(output, tui.FormatSnapshot(r.Snapshot(), time.Now())); err != nil {
			return err
		}
		select {
		case <-done:
			return nil
		case <-r.Changes():
		}
	}
}
