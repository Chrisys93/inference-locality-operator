// Command decider scores model candidates with semantic-router's own cache-affinity estimator
// (pkg/selection.ComputeCacheAffinityAdjustments), so the side-call demo routes exactly as the Router would.
//
// One JSON object per input line:
//
//	{"candidates":["big-a","big-c"],"base":{"big-a":0.51,"big-c":0.49},"ctx":{...CacheAffinityContext...}}
//
// and one per output line: {"adjustments":{...},"w_req":...,"lambda":...}. With ctx.WarmModels absent the estimator
// behaves as on semantic-router main (last model only); with it, as with the #8821 change.
package main

import (
	"bufio"
	"encoding/json"
	"os"
	"time"

	"github.com/vllm-project/semantic-router/src/semantic-router/pkg/config"
	"github.com/vllm-project/semantic-router/src/semantic-router/pkg/selection"
)

type input struct {
	Candidates []string `json:"candidates"`
	Base       map[string]float64
	Ctx        struct {
		TurnIndex          int                `json:"turn_index"`
		PreviousModel      string             `json:"previous_model"`
		PromptCacheKey     string             `json:"prompt_cache_key"`
		HistoryTokens      int                `json:"history_tokens"`
		ContextTokens      int                `json:"context_tokens"`
		WarmModelsIdleSecs map[string]float64 `json:"warm_models_idle_s"`
	} `json:"ctx"`
}

type output struct {
	Adjustments map[string]float64 `json:"adjustments"`
	WReq        float64            `json:"w_req"`
	Lambda      float64            `json:"lambda"`
	Error       string             `json:"error,omitempty"`
}

func main() {
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<24)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		var req input
		if err := json.Unmarshal(in.Bytes(), &req); err != nil {
			_ = out.Encode(output{Error: err.Error()})
			continue
		}
		ctx := &selection.CacheAffinityContext{
			TurnIndex: req.Ctx.TurnIndex, PreviousModel: req.Ctx.PreviousModel, PromptCacheKey: req.Ctx.PromptCacheKey,
			HistoryTokens: req.Ctx.HistoryTokens, ContextTokens: req.Ctx.ContextTokens,
		}
		if req.Ctx.WarmModelsIdleSecs != nil {
			ctx.WarmModels = make(map[string]time.Duration, len(req.Ctx.WarmModelsIdleSecs))
			for m, s := range req.Ctx.WarmModelsIdleSecs {
				ctx.WarmModels[m] = time.Duration(s * float64(time.Second))
			}
		}
		refs := make([]config.ModelRef, len(req.Candidates))
		for i, c := range req.Candidates {
			refs[i] = config.ModelRef{Model: c}
		}
		res := selection.ComputeCacheAffinityAdjustments(ctx, refs, req.Base)
		_ = out.Encode(output{Adjustments: res.Adjustments, WReq: res.WReq, Lambda: res.LambdaReq})
	}
}
