package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/thisaruRasanjana/agentwal/internal/engine"
	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/obs"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = cmdRun(os.Args[2:])
	case "inspect":
		err = cmdInspect(os.Args[2:])
	case "verify-log":
		err = cmdVerifyLog(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "agentwal: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: agentwal <run|inspect|verify-log> [flags]")
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	dataDir := fs.String("data", "data", "data directory for runs and blobs")
	task := fs.String("task", "", "task prompt to execute")
	model := fs.String("model", "scripted-v1", "model identifier")
	workDir := fs.String("workdir", ".", "working directory for fs tools")
	maxSteps := fs.Int("max-steps", 30, "maximum LLM steps")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *task == "" {
		return fmt.Errorf("--task is required")
	}

	reg := tools.NewRegistry()
	if err := reg.Register(tools.NewCalcTool()); err != nil {
		return err
	}
	if err := reg.Register(tools.NewFSReadTool(*workDir)); err != nil {
		return err
	}
	if err := reg.Register(tools.NewFSWriteTool(*workDir)); err != nil {
		return err
	}

	// Real Anthropic adapter arrives in M5; M3 runs with the scripted provider.
	provider := llm.NewScriptedProvider(llm.Response{
		Text:       fmt.Sprintf("[scripted] completed task: %s", *task),
		StopReason: "end_turn",
	})

	res, err := engine.Run(context.Background(), engine.Config{
		DataDir: *dataDir,
		Task:    *task,
		Agent: events.AgentConfig{
			Model: *model,
			Tools: []string{"calc", "fs_read", "fs_write"},
		},
		Limits:   events.Limits{MaxSteps: *maxSteps},
		Provider: provider,
		Tools:    reg,
	})
	if err != nil {
		return err
	}
	fmt.Println(res.RunID)
	return nil
}

func cmdInspect(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	dataDir := fs.String("data", "data", "data directory")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: agentwal inspect [--data dir] [--json] <run_id>")
	}
	runID := fs.Arg(0)

	envs, err := engine.LoadEnvelopes(*dataDir, runID)
	if err != nil {
		return err
	}
	entries, err := obs.BuildTimeline(envs)
	if err != nil {
		return err
	}
	if *asJSON {
		raw, err := obs.FormatTimelineJSON(entries)
		if err != nil {
			return err
		}
		fmt.Println(string(raw))
		return nil
	}
	fmt.Print(obs.FormatTimeline(entries))
	return nil
}

func cmdVerifyLog(args []string) error {
	fs := flag.NewFlagSet("verify-log", flag.ContinueOnError)
	dataDir := fs.String("data", "data", "data directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: agentwal verify-log [--data dir] <run_id>")
	}
	runID := fs.Arg(0)

	rep, err := engine.VerifyRun(*dataDir, runID)
	if err != nil {
		return err
	}
	fmt.Printf("ok: run=%s segments=%d records=%d last_seq=%d blobs=%d lock_held=%v\n",
		rep.WAL.RunID, rep.WAL.Segments, rep.WAL.ValidRecords, rep.WAL.LastSeq, rep.BlobsChecked, rep.WAL.LockHeld)
	return nil
}
