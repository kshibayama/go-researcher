# go-researcher

Go-based research agent pipeline that uses LangGraph (smallnest/langgraphgo) plus LangChainGo's OpenAI client to generate search queries, simulate parallel research, and synthesize a final report.

## What it does

- Prompts for a research topic.
- Generates three search queries with the LLM.
- Runs simulated parallel "research" for each query.
- Summarizes the combined results into a final report.

Note: The search step is currently mocked; it does not call a real search API.

## Requirements

- Go (see `go.mod` for the required version).
- An OpenAI API key.

## Environment variables

- `OPENAI_API_KEY` (required): API key used by the OpenAI client.

## How to run

```bash
go run .
```

You will be prompted for a topic. Press Enter to use the default example topic.
