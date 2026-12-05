package workflow

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
)

// ValidateJSONSchema validates data against a subset of JSON Schema Draft 2020-12:
// type (object, array, string, number, integer, boolean, null), required, properties, items, enum.
func ValidateJSONSchema(data any, schema map[string]any) error {
	if len(schema) == 0 {
		return nil
	}
	return validateValue("$", data, schema)
}

// ExtractAndValidateJSON strips optional markdown ```json fences, unmarshals the JSON payload,
// and validates it against schema.
func ExtractAndValidateJSON(raw string, schema map[string]any) (any, error) {
	cleaned := stripJSONFences(raw)
	if cleaned == "" {
		return nil, fmt.Errorf("empty JSON output")
	}

	var parsed any
	if err := json.Unmarshal([]byte(cleaned), &parsed); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	if err := ValidateJSONSchema(parsed, schema); err != nil {
		return nil, err
	}
	return parsed, nil
}

func stripJSONFences(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "```") {
		if nl := strings.IndexByte(s, '\n'); nl >= 0 {
			body := s[nl+1:]
			if end := strings.LastIndex(body, "```"); end >= 0 {
				return strings.TrimSpace(body[:end])
			}
		}
	}
	// Also handle a fenced block embedded inside surrounding prose.
	if start := strings.Index(s, "```json"); start >= 0 {
		rest := s[start+len("```json"):]
		if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
			body := rest[nl+1:]
			if end := strings.Index(body, "```"); end >= 0 {
				return strings.TrimSpace(body[:end])
			}
		}
	}
	return s
}

func validateValue(path string, data any, schema map[string]any) error {
	if len(schema) == 0 {
		return nil
	}

	if rawEnum, ok := schema["enum"]; ok {
		enumSlice, ok := toAnySlice(rawEnum)
		if !ok {
			return fmt.Errorf("%s: schema enum must be an array", path)
		}
		matched := false
		for _, candidate := range enumSlice {
			if jsonValuesEqual(data, candidate) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%s: value %v is not in enum %v", path, data, enumSlice)
		}
	}

	if rawType, ok := schema["type"]; ok {
		if err := validateType(path, data, rawType); err != nil {
			return err
		}
	}

	if obj, isObj := data.(map[string]any); isObj {
		if rawReq, ok := schema["required"]; ok {
			reqKeys, err := toStringSlice(rawReq)
			if err != nil {
				return fmt.Errorf("%s: schema required: %w", path, err)
			}
			for _, key := range reqKeys {
				if _, exists := obj[key]; !exists {
					return fmt.Errorf("%s: missing required property %q", path, key)
				}
			}
		}

		if rawProps, ok := schema["properties"]; ok {
			props, ok := rawProps.(map[string]any)
			if !ok {
				return fmt.Errorf("%s: schema properties must be an object", path)
			}
			for key, propSchemaRaw := range props {
				val, exists := obj[key]
				if !exists {
					continue
				}
				propSchema, ok := propSchemaRaw.(map[string]any)
				if !ok {
					continue
				}
				if err := validateValue(path+"."+key, val, propSchema); err != nil {
					return err
				}
			}
		}
	}

	if arr, isArr := data.([]any); isArr {
		if rawItems, ok := schema["items"]; ok {
			if itemSchema, ok := rawItems.(map[string]any); ok {
				for i, elem := range arr {
					if err := validateValue(fmt.Sprintf("%s[%d]", path, i), elem, itemSchema); err != nil {
						return err
					}
				}
			}
		}
	}

	return nil
}

func validateType(path string, data any, rawType any) error {
	var allowedTypes []string
	switch t := rawType.(type) {
	case string:
		allowedTypes = []string{t}
	case []string:
		allowedTypes = t
	case []any:
		for _, item := range t {
			s, ok := item.(string)
			if !ok {
				return fmt.Errorf("%s: invalid type list element %T", path, item)
			}
			allowedTypes = append(allowedTypes, s)
		}
	default:
		return fmt.Errorf("%s: unsupported schema type declaration %T", path, rawType)
	}

	for _, expected := range allowedTypes {
		if matchesType(data, expected) {
			return nil
		}
	}
	return fmt.Errorf("%s: expected type %v, got %T", path, allowedTypes, data)
}

func matchesType(data any, expected string) bool {
	switch expected {
	case "null":
		return data == nil
	case "object":
		_, ok := data.(map[string]any)
		return ok
	case "array":
		_, ok := data.([]any)
		return ok
	case "string":
		_, ok := data.(string)
		return ok
	case "boolean":
		_, ok := data.(bool)
		return ok
	case "number":
		_, ok := asFloat64(data)
		return ok
	case "integer":
		v, ok := asFloat64(data)
		return ok && !math.IsNaN(v) && !math.IsInf(v, 0) && math.Trunc(v) == v
	default:
		return false
	}
}

func asFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func jsonValuesEqual(a, b any) bool {
	if fa, okA := asFloat64(a); okA {
		if fb, okB := asFloat64(b); okB {
			return fa == fb
		}
	}
	return reflect.DeepEqual(a, b)
}

func toAnySlice(v any) ([]any, bool) {
	switch s := v.(type) {
	case []any:
		return s, true
	case []string:
		out := make([]any, len(s))
		for i, item := range s {
			out[i] = item
		}
		return out, true
	default:
		return nil, false
	}
}

func toStringSlice(v any) ([]string, error) {
	switch s := v.(type) {
	case []string:
		return s, nil
	case []any:
		out := make([]string, 0, len(s))
		for _, item := range s {
			str, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("expected string element, got %T", item)
			}
			out = append(out, str)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("expected array of strings, got %T", v)
	}
}
