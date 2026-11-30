package processor

import (
	"reflect"
	"testing"
)

func TestJsonExtractor(t *testing.T) {
	app := &App{}

	tests := []struct {
		name     string
		input    string
		expected [][]int
	}{
		{
			name:     "single object",
			input:    `{"a":1}`,
			expected: [][]int{{0, 7}}, // кінець = len 7
		},
		{
			name:  "two objects back-to-back",
			input: `{"a":1}{"b":2}`,
			expected: [][]int{
				{0, 7},
				{7, 14},
			},
		},
		{
			name:  "nested empty object",
			input: `{"a":{}}{"b":2}`,
			expected: [][]int{
				{0, 8},
				{8, 15},
			},
		},
		{
			name:     "incomplete object only",
			input:    `{"a":1`,
			expected: [][]int{},
		},
		{
			name:  "with newline split",
			input: "{\"x\":1}\n{\"y\":2}",
			expected: [][]int{
				{0, 7},
				{8, 15},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := app.JsonExtractor(tc.input)
			if !reflect.DeepEqual(got, tc.expected) {
				t.Errorf("JsonExtractor(%q) = %v, want %v", tc.input, got, tc.expected)
			}
		})
	}
}
