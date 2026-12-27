package messaging

import (
	"strings"
	"testing"
)

func TestRequestRejectsAmbiguousOrIncompleteJSON(t *testing.T) {
	j := newJob()
	b, err := encode(Request{Subject: Requested, EventID: EventID(j.ID, "request"), Job: j})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = decodeRequest(b); err != nil {
		t.Fatal(err)
	}
	valid := string(b)
	for _, malformed := range []string{
		strings.Replace(valid, `"mixed":false`, `"mixed":null`, 1),
		strings.Replace(valid, `"language":"","mixed":false`, `"language":""`, 1),
		strings.Replace(valid, `"workspace_id":null`, `"workspace_id":null,"workspace_id":"different"`, 1),
		strings.Replace(valid, `"asr_options":{"language":"","mixed":false}`, `"asr_options":null`, 1),
		strings.Replace(valid, `"language":"","mixed":false`, `"language":"en","language":"ru","mixed":false`, 1),
		strings.Replace(valid, `"mixed":false`, `"mixed":false,"access_token":"private"`, 1),
		valid + `{}`,
	} {
		if malformed == valid {
			t.Fatal("malformed fixture unchanged")
		}
		if _, err := decodeRequest([]byte(malformed)); err == nil {
			t.Fatal("ambiguous/incomplete request accepted")
		}
	}
}
