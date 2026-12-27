package speech

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"
)

var ErrInvalid = errors.New("invalid speech contract")

// DecodeStrict enforces required fields, explicit nullable values, exact field
// names, no unknown/duplicate keys and one JSON value. Domain Validate adds the
// semantic invariants. Never include private payloads in returned errors.
func DecodeStrict(data []byte, out any) error {
	if !utf8.Valid(data) {
		return ErrInvalid
	}
	typ := reflect.TypeOf(out)
	if typ == nil || typ.Kind() != reflect.Pointer {
		return ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := shape(d, typ.Elem(), 0); err != nil {
		return ErrInvalid
	}
	if _, err := d.Token(); err != io.EOF {
		return ErrInvalid
	}
	if err := json.Unmarshal(data, out); err != nil {
		return ErrInvalid
	}
	return nil
}
func fields(t reflect.Type, m map[string]reflect.Type) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Anonymous {
			fields(f.Type, m)
			continue
		}
		name := strings.Split(f.Tag.Get("json"), ",")[0]
		if name != "" && name != "-" {
			m[name] = f.Type
		}
	}
}
func shape(d *json.Decoder, t reflect.Type, depth int) error {
	if depth > 32 {
		return ErrInvalid
	}
	v, err := d.Token()
	if err != nil {
		return err
	}
	if t.Kind() == reflect.Pointer {
		if v == nil {
			return nil
		}
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct:
		if v != json.Delim('{') {
			return ErrInvalid
		}
		fs := map[string]reflect.Type{}
		fields(t, fs)
		seen := map[string]bool{}
		for d.More() {
			k, e := d.Token()
			if e != nil {
				return e
			}
			key, ok := k.(string)
			ft, known := fs[key]
			if !ok || !known || seen[key] {
				return ErrInvalid
			}
			seen[key] = true
			if e = shape(d, ft, depth+1); e != nil {
				return e
			}
		}
		if len(seen) != len(fs) {
			return ErrInvalid
		}
		_, err = d.Token()
		return err
	case reflect.Slice:
		if v != json.Delim('[') {
			return ErrInvalid
		}
		for d.More() {
			if err = shape(d, t.Elem(), depth+1); err != nil {
				return err
			}
		}
		_, err = d.Token()
		return err
	case reflect.String:
		if _, ok := v.(string); !ok {
			return ErrInvalid
		}
	case reflect.Bool:
		if _, ok := v.(bool); !ok {
			return ErrInvalid
		}
	case reflect.Int, reflect.Int64, reflect.Float64:
		if _, ok := v.(json.Number); !ok {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}

func DecodeTranscript(data []byte) (Transcript, error) {
	var t Transcript
	if len(data) == 0 || len(data) > MaxArtifactBytes {
		return t, ErrInvalid
	}
	if err := DecodeStrict(data, &t); err != nil {
		return t, err
	}
	if err := t.Validate(); err != nil {
		return t, ErrInvalid
	}
	return t, nil
}
