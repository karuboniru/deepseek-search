package adapter

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestContinuationPausesWithLatestReusedToolCallsInOrder(t *testing.T) {
	engine := NewEngine(nil, Options{})
	model, requests := scriptedModel(t,
		`{"output":[
			{"type":"function_call","name":"lookup","call_id":"second","arguments":"{\"query\":\"old second\"}"},
			{"type":"function_call","name":"lookup","call_id":"first","arguments":"{\"query\":\"old first\"}"},
			{"type":"function_call","name":"lookup","call_id":"retired","arguments":"{}"}
		]}`,
		`{"output":[
			{"type":"function_call","name":"lookup","call_id":"first","arguments":"{\"query\":\"new first\"}"},
			{"type":"function_call","name":"lookup","call_id":"extra","arguments":"{}"},
			{"type":"function_call","name":"lookup","call_id":"second","arguments":"{\"query\":\"new second\"}"}
		]}`,
		`{"status":"completed","output":[]}`,
	)
	ctx := context.Background()
	run := func(body string) []byte {
		t.Helper()
		result, err := engine.Run(ctx, "tenant", []byte(body), model)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}

	first, err := object(run(`{"input":"Question","tools":[{"type":"function","name":"lookup"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	second, err := object(run(fmt.Sprintf(`{"previous_response_id":%q,"input":[
		{"type":"function_call_output","call_id":"second","output":"old second result"},
		{"type":"function_call_output","call_id":"first","output":"old first result"},
		{"type":"function_call_output","call_id":"retired","output":"retired result"}
	]}`, stringValue(first["id"]))))
	if err != nil {
		t.Fatal(err)
	}
	paused, err := object(run(fmt.Sprintf(`{"previous_response_id":%q,"input":[
		{"type":"function_call_output","call_id":"extra","output":"extra result"}
	]}`, stringValue(second["id"]))))
	if err != nil {
		t.Fatal(err)
	}
	if len(*requests) != 2 {
		t.Fatalf("model ran before all results arrived, got %d requests", len(*requests))
	}

	items, err := inputItems(paused["output"])
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		id        string
		arguments string
	}{
		{id: "first", arguments: `{"query":"new first"}`},
		{id: "second", arguments: `{"query":"new second"}`},
	}
	if len(items) != len(want) {
		t.Fatalf("paused output = %s, want two pending calls", paused["output"])
	}
	for i, expected := range want {
		item, _ := object(items[i])
		if stringValue(item["call_id"]) != expected.id || stringValue(item["arguments"]) != expected.arguments {
			t.Errorf("paused output item %d = %s, want %s with arguments %s", i, items[i], expected.id, expected.arguments)
		}
	}

	resume := func(input string) string {
		return fmt.Sprintf(`{"previous_response_id":%q,"input":%s}`, stringValue(paused["id"]), input)
	}
	for _, tt := range []struct {
		name  string
		input string
		id    string
	}{
		{
			name:  "result from an older batch",
			input: `[{"type":"function_call_output","call_id":"retired","output":"stale"}]`,
			id:    "retired",
		},
		{
			name:  "result already supplied to this batch",
			input: `[{"type":"function_call_output","call_id":"extra","output":"repeated"}]`,
			id:    "extra",
		},
		{
			name:  "result for a pending call with the wrong type",
			input: `[{"type":"custom_tool_call_output","call_id":"first","output":"wrong type"}]`,
			id:    "first",
		},
		{
			name: "duplicate result for a pending call",
			input: `[
				{"type":"function_call_output","call_id":"first","output":"valid"},
				{"type":"function_call_output","call_id":"first","output":"duplicate"}
			]`,
			id: "first",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := engine.Run(ctx, "tenant", []byte(resume(tt.input)), model)
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("call_id %q", tt.id)) {
				t.Errorf("resume error = %v, want rejection for call_id %q", err, tt.id)
			}
			if len(*requests) != 2 {
				t.Fatalf("rejected resume reached the model, got %d requests", len(*requests))
			}
		})
	}

	run(resume(`[
		{"type":"function_call_output","call_id":"first","output":"new first result"},
		{"type":"function_call_output","call_id":"second","output":"new second result"}
	]`))
	if len(*requests) != 3 {
		t.Fatalf("model got %d requests, want 3 after all results arrived", len(*requests))
	}
}
