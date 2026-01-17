package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/smallnest/langgraphgo/graph"
	"github.com/tmc/langchaingo/llms"
	"github.com/tmc/langchaingo/llms/openai"
)

// 1. 状態（State）の定義
// smallnest 版では構造体のフィールドが自動的にマージされる仕組みを利用できます
type AgentState struct {
	Topic       string   `langgraph:"topic"`
	Queries     []string `langgraph:"queries"`
	SearchData  []string `langgraph:"search_data"`
	FinalReport string   `langgraph:"final_report"`
}

type tavilySearchRequest struct {
	APIKey     string `json:"api_key"`
	Query      string `json:"query"`
	MaxResults int    `json:"max_results"`
}

type tavilySearchResponse struct {
	Results []struct {
		Title   string `json:"title"`
		URL     string `json:"url"`
		Content string `json:"content"`
	} `json:"results"`
}

func searchTavily(ctx context.Context, apiKey, query string) (string, error) {
	reqBody := tavilySearchRequest{
		APIKey:     apiKey,
		Query:      query,
		MaxResults: 3,
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.tavily.com/search", strings.NewReader(string(bodyBytes)))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("tavily search failed: status %d", resp.StatusCode)
	}

	var parsed tavilySearchResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", err
	}

	var b strings.Builder
	for _, r := range parsed.Results {
		fmt.Fprintf(&b, "Title: %s\nURL: %s\nSummary: %s\n\n", r.Title, r.URL, r.Content)
	}

	return strings.TrimSpace(b.String()), nil
}

func main() {
	ctx := context.Background()

	// LLM 初期化
	llm, err := openai.New()
	if err != nil {
		log.Fatalf("LLMの初期化に失敗: %v", err)
	}

	tavilyKey := strings.TrimSpace(os.Getenv("TAVILY_API_KEY"))
	if tavilyKey == "" {
		log.Fatal("TAVILY_API_KEY が設定されていません")
	}

	// 2. グラフの作成 (Generics を使用)
	workflow := graph.NewStateGraph[AgentState]()

	// --- ノードの定義 ---

	// Planner: 検索クエリを生成
	workflow.AddNode("planner", "検索クエリを生成する", func(ctx context.Context, state AgentState) (AgentState, error) {
		fmt.Println(">> [Planner] 調査計画を立てています...")
		prompt := fmt.Sprintf("「%s」について詳細に調査するため、Google検索用のクエリを3つ、改行区切りで作成してください。余計な説明は不要です。", state.Topic)
		
		res, err := llms.GenerateFromSinglePrompt(ctx, llm, prompt)
		if err != nil {
			return AgentState{}, err
		}
		
		state.Queries = strings.Split(strings.TrimSpace(res), "\n")
		return state, nil
	})

	// Researcher: Goroutine を使った並列検索
	workflow.AddNode("researcher", "検索を並列実行する", func(ctx context.Context, state AgentState) (AgentState, error) {
		fmt.Printf(">> [Researcher] %d 個のクエリを並列実行中...\n", len(state.Queries))
		
		var wg sync.WaitGroup
		var mu sync.Mutex
		results := make([]string, 0)
		errCh := make(chan error, len(state.Queries))

		for _, q := range state.Queries {
			wg.Add(1)
			go func(query string) {
				defer wg.Done()
				data, err := searchTavily(ctx, tavilyKey, query)
				if err != nil {
					errCh <- err
					return
				}
				
				mu.Lock()
				results = append(results, data)
				mu.Unlock()
			}(q)
		}
		wg.Wait()
		close(errCh)

		if err := <-errCh; err != nil {
			return AgentState{}, err
		}
		
		state.SearchData = results
		return state, nil
	})

	// Summarizer: 情報を統合
	workflow.AddNode("summarizer", "調査結果を統合する", func(ctx context.Context, state AgentState) (AgentState, error) {
		fmt.Println(">> [Summarizer] レポートを執筆中...")
		allData := strings.Join(state.SearchData, "\n")
		prompt := fmt.Sprintf("以下の調査データに基づき、「%s」に関する包括的なレポートを作成してください。\n\n調査データ:\n%s", state.Topic, allData)
		
		res, err := llms.GenerateFromSinglePrompt(ctx, llm, prompt)
		if err != nil {
			return AgentState{}, err
		}
		
		state.FinalReport = res
		return state, nil
	})

	// --- エッジの構築 ---
	workflow.SetEntryPoint("planner")
	workflow.AddEdge("planner", "researcher")
	workflow.AddEdge("researcher", "summarizer")
	workflow.AddEdge("summarizer", graph.END)

	// 3. コンパイルと実行
	app, err := workflow.Compile()
	if err != nil {
		log.Fatalf("グラフのコンパイルに失敗: %v", err)
	}

	reader := bufio.NewReader(os.Stdin)
	fmt.Print("調査トピックを入力してください: ")
	topicInput, err := reader.ReadString('\n')
	if err != nil {
		log.Fatalf("トピックの入力に失敗: %v", err)
	}
	topic := strings.TrimSpace(topicInput)
	if topic == "" {
		topic = "2026年の日本におけるWeb3の活用事例"
	}

	initialState := AgentState{Topic: topic}
	result, err := app.Invoke(ctx, initialState)
	if err != nil {
		log.Fatalf("実行エラー: %v", err)
	}

	fmt.Printf("\n--- 調査完了 ---\n%s\n", result.FinalReport)
}
