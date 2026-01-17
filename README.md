# go-researcher

Go-based research agent pipeline that uses LangGraph (smallnest/langgraphgo), LangChainGo's OpenAI client, and Tavily Search to generate search queries, retrieve sources, and synthesize a final report.

## What it does

- Prompts for a research topic.
- Generates three search queries with the LLM.
- Runs parallel Tavily searches for each query.
- Summarizes the combined results into a final report.

## Requirements

- Go (see `go.mod` for the required version).
- An OpenAI API key.
- A Tavily API key.

## Environment variables

- `OPENAI_API_KEY` (required): API key used by the OpenAI client.
- `TAVILY_API_KEY` (required): API key used to call Tavily Search.

## How to run

```bash
go run .
```

You will be prompted for a topic. Press Enter to use the default example topic.
