package speech_test

import (
	"encoding/json"
	speech "github.com/DictAI/Microservices/contracts/speech"
	"os"
	"strings"
	"testing"
)

func TestCanonicalFixturesAndStrictShape(t *testing.T) {
	for _, name := range []string{"anonymous", "no-speech", "overlap-multilingual", "unknown"} {
		b, err := os.ReadFile("examples/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = speech.DecodeTranscript(b); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	b, _ := os.ReadFile("examples/anonymous.json")
	var obj map[string]any
	_ = json.Unmarshal(b, &obj)
	for _, field := range []string{"language", "schema_version", "access", "segments"} {
		t.Run("missing-"+field, func(t *testing.T) {
			var v map[string]any
			_ = json.Unmarshal(b, &v)
			delete(v, field)
			x, _ := json.Marshal(v)
			if _, err := speech.DecodeTranscript(x); err == nil {
				t.Fatal("missing field accepted")
			}
		})
	}
	for _, bad := range []string{strings.Replace(string(b), "{", "{\"schema_version\":\"dictai-transcript/v1\",", 1), strings.Replace(string(b), "\"schema_version\"", "\"Schema_version\"", 1), string(b) + " {}", strings.Replace(string(b), "\"access\": {", "\"extra\": 1, \"access\": {", 1)} {
		if _, err := speech.DecodeTranscript([]byte(bad)); err == nil {
			t.Fatal("invalid JSON contract accepted")
		}
	}
}
