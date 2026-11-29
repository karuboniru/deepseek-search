package adapter

import (
	"context"
	"encoding/json"
	"testing"
)

func TestReplayOrdinaryToolHistoryIsForwarded(t *testing.T) {
	const ordinaryHistory = `
		{"type":"function_call_output","call_id":"omitted","output":[{"type":"input_text","text":"historical result"}]},
		{"type":"reasoning","encrypted_content":"opaque"},
		{"type":"function_call","id":"fc_1","name":"lookup","call_id":"reused","arguments":"{\"query\":\"first\"}"},
		{"type":"custom_tool_call","id":"ct_1","name":"terminal","call_id":"reused","input":"second"},
		{"type":"custom_tool_call_output","call_id":"reused","output":"done"},
		{"type":"message","role":"user","content":[{"type":"input_text","text":"new question"}]}`
	for _, test := range []struct {
		name     string
		previous string
		input    string
	}{
		{
			name:  "result without call",
			input: `[{"type":"custom_tool_call_output","call_id":"omitted","output":"retained result"}]`,
		},
		{
			name:  "stateless expanded transcript",
			input: `[` + ordinaryHistory + `]`,
		},
		{
			name:     "compacted transcript with missing response",
			previous: `,"previous_response_id":"expired"`,
			input:    `[{"type":"compaction","encrypted_content":"prior summary"},` + ordinaryHistory + `]`,
		},
	} {
		for _, run := range []struct {
			name  string
			apply func(*Engine, context.Context, string, []byte, Model) ([]byte, error)
		}{
			{name: "responses", apply: (*Engine).Run},
			{name: "compact", apply: (*Engine).Compact},
		} {
			t.Run(test.name+"/"+run.name, func(t *testing.T) {
				var want []json.RawMessage
				if err := json.Unmarshal([]byte(test.input), &want); err != nil {
					t.Fatal(err)
				}
				body := []byte(`{"input":` + test.input + test.previous + `}`)
				model, requests := scriptedModel(t, `{"output":[]}`)
				if _, err := run.apply(NewEngine(nil, Options{}), context.Background(), "tenant", body, model); err != nil {
					t.Fatal(err)
				}
				requireModelHistory(t, *requests, want)
			})
		}
	}
}
