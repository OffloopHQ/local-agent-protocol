package workflow

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

// FanoutSpec configures a bounded concurrent fan-out over inline JSON items or a CSV file.
type FanoutSpec struct {
	Items          []map[string]any `json:"items,omitempty" yaml:"items,omitempty"`
	CSVPath        string           `json:"csvPath,omitempty" yaml:"csvPath,omitempty"`
	IDColumn       string           `json:"idColumn,omitempty" yaml:"idColumn,omitempty"`
	Driver         string           `json:"driver,omitempty" yaml:"driver,omitempty"`
	Cwd            string           `json:"cwd,omitempty" yaml:"cwd,omitempty"`
	PromptTemplate string           `json:"promptTemplate" yaml:"promptTemplate"`
	WorkspaceMode  string           `json:"workspaceMode,omitempty" yaml:"workspaceMode,omitempty"`
	FailurePolicy  string           `json:"failurePolicy,omitempty" yaml:"failurePolicy,omitempty"` // "partial_ok" (default) | "fail_fast"
	MaxConcurrency int              `json:"maxConcurrency,omitempty" yaml:"maxConcurrency,omitempty"`
	OutputSchema   map[string]any   `json:"outputSchema,omitempty" yaml:"outputSchema,omitempty"`
	Gate           *GateSpec        `json:"gate,omitempty" yaml:"gate,omitempty"`
}

// FanoutItemResult holds the execution outcome for a single fan-out item.
type FanoutItemResult struct {
	ID               string `json:"id"`
	Index            int    `json:"index"`
	Output           string `json:"output,omitempty"`
	StructuredOutput any    `json:"structuredOutput,omitempty"`
	Error            string `json:"error,omitempty"`
}

// FanoutResult aggregates all item results in input order.
type FanoutResult struct {
	Total     int                `json:"total"`
	Succeeded int                `json:"succeeded"`
	Failed    int                `json:"failed"`
	Results   []FanoutItemResult `json:"results"`
}

// RunFanout executes a bounded goroutine pool over items from spec.Items or spec.CSVPath.
func RunFanout(ctx context.Context, exec Executor, spec FanoutSpec) (*FanoutResult, error) {
	if exec == nil {
		return nil, errors.New("workflow: executor is nil")
	}
	items, err := loadFanoutItems(spec)
	if err != nil {
		return nil, err
	}

	policy := spec.FailurePolicy
	if policy == "" {
		policy = "partial_ok"
	}
	if policy != "partial_ok" && policy != "fail_fast" {
		return nil, fmt.Errorf("workflow: invalid fanout failurePolicy %q", policy)
	}

	maxConc := spec.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 4
	}
	if len(items) > 0 && maxConc > len(items) {
		maxConc = len(items)
	}

	res := &FanoutResult{
		Total:   len(items),
		Results: make([]FanoutItemResult, len(items)),
	}
	if len(items) == 0 {
		return res, nil
	}

	poolCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type job struct {
		index int
		item  map[string]any
	}
	jobs := make(chan job, len(items))
	for i, item := range items {
		jobs <- job{index: i, item: item}
	}
	close(jobs)

	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)

	worker := func() {
		defer wg.Done()
		for j := range jobs {
			id := resolveItemID(j.item, spec.IDColumn, j.index)
			if poolCtx.Err() != nil {
				res.Results[j.index] = FanoutItemResult{
					ID:    id,
					Index: j.index,
					Error: poolCtx.Err().Error(),
				}
				continue
			}

			prompt := renderPromptTemplate(spec.PromptTemplate, j.item)
			stepRes, stepErr := ExecuteWithControls(poolCtx, exec, StepRequest{
				Driver:        spec.Driver,
				Cwd:           spec.Cwd,
				Prompt:        prompt,
				WorkspaceMode: spec.WorkspaceMode,
				OutputSchema:  spec.OutputSchema,
				Gate:          spec.Gate,
			})
			if stepErr != nil {
				res.Results[j.index] = FanoutItemResult{
					ID:    id,
					Index: j.index,
					Error: stepErr.Error(),
				}
				if policy == "fail_fast" {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("fanout item %s (index %d): %w", id, j.index, stepErr)
					}
					mu.Unlock()
					cancel()
				}
				continue
			}

			res.Results[j.index] = FanoutItemResult{
				ID:               id,
				Index:            j.index,
				Output:           stepRes.Output,
				StructuredOutput: stepRes.StructuredOutput,
			}
		}
	}

	wg.Add(maxConc)
	for range maxConc {
		go worker()
	}
	wg.Wait()

	for _, r := range res.Results {
		if r.Error == "" {
			res.Succeeded++
		} else {
			res.Failed++
		}
	}

	if policy == "fail_fast" && firstErr != nil {
		return res, firstErr
	}
	return res, nil
}

func loadFanoutItems(spec FanoutSpec) ([]map[string]any, error) {
	if len(spec.Items) > 0 {
		return spec.Items, nil
	}
	if strings.TrimSpace(spec.CSVPath) == "" {
		return nil, nil
	}
	f, err := os.Open(spec.CSVPath)
	if err != nil {
		return nil, fmt.Errorf("workflow: open csv %s: %w", spec.CSVPath, err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	headers, err := r.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, fmt.Errorf("workflow: read csv header: %w", err)
	}
	for i := range headers {
		headers[i] = strings.TrimSpace(headers[i])
	}

	var items []map[string]any
	for {
		row, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("workflow: read csv row: %w", err)
		}
		item := make(map[string]any, len(headers))
		for i, h := range headers {
			if i < len(row) {
				item[h] = row[i]
			} else {
				item[h] = ""
			}
		}
		items = append(items, item)
	}
	return items, nil
}

func resolveItemID(item map[string]any, idCol string, index int) string {
	if idCol != "" {
		if v, ok := item[idCol]; ok && fmt.Sprint(v) != "" {
			return fmt.Sprint(v)
		}
	}
	if v, ok := item["id"]; ok && fmt.Sprint(v) != "" {
		return fmt.Sprint(v)
	}
	return fmt.Sprintf("item-%d", index)
}

func renderPromptTemplate(tmpl string, item map[string]any) string {
	out := tmpl
	for k, v := range item {
		out = strings.ReplaceAll(out, "{"+k+"}", fmt.Sprint(v))
	}
	return out
}
