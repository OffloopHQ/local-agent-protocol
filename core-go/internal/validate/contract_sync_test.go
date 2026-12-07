package validate

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/spec"
)

func loadSchemaDoc(t *testing.T) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(spec.SchemaV01JSON, &doc); err != nil {
		t.Fatalf("spec.SchemaV01JSON is invalid JSON: %v", err)
	}
	return doc
}

func loadMethodsDoc(t *testing.T) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(spec.MethodsV01JSON, &doc); err != nil {
		t.Fatalf("spec.MethodsV01JSON is invalid JSON: %v", err)
	}
	return doc
}

func walkJSON(v any, path string, fn func(path string, obj map[string]any)) {
	switch x := v.(type) {
	case map[string]any:
		fn(path, x)
		for k, child := range x {
			walkJSON(child, path+"."+k, fn)
		}
	case []any:
		for i, child := range x {
			walkJSON(child, path+"["+string(rune('0'+i%10))+"]", fn)
		}
	}
}

func TestSpecJSONValidAndPatternsCompileRE2(t *testing.T) {
	schemaDoc := loadSchemaDoc(t)
	methodsDoc := loadMethodsDoc(t)

	patternCount := 0
	walkJSON(schemaDoc, "schema", func(path string, obj map[string]any) {
		if p, ok := obj["pattern"].(string); ok {
			patternCount++
			if _, err := regexp.Compile(p); err != nil {
				t.Errorf("%s.pattern %q failed Go RE2 regexp.Compile: %v", path, p, err)
			}
		}
	})
	if patternCount == 0 {
		t.Fatalf("expected at least one regex pattern in schema.json")
	}

	walkJSON(methodsDoc, "methods", func(path string, obj map[string]any) {
		if p, ok := obj["pattern"].(string); ok {
			if _, err := regexp.Compile(p); err != nil {
				t.Errorf("%s.pattern %q failed Go RE2 regexp.Compile: %v", path, p, err)
			}
		}
	})
}

func TestSpecAllRefsResolve(t *testing.T) {
	schemaDoc := loadSchemaDoc(t)
	methodsDoc := loadMethodsDoc(t)

	defs, ok := schemaDoc["$defs"].(map[string]any)
	if !ok || len(defs) == 0 {
		t.Fatalf("schema.json missing $defs object")
	}

	schemaRefs := 0
	walkJSON(schemaDoc, "schema", func(path string, obj map[string]any) {
		ref, ok := obj["$ref"].(string)
		if !ok {
			return
		}
		schemaRefs++
		const prefix = "#/$defs/"
		if !strings.HasPrefix(ref, prefix) {
			t.Errorf("%s.$ref %q must start with %q", path, ref, prefix)
			return
		}
		target := strings.TrimPrefix(ref, prefix)
		if _, exists := defs[target]; !exists {
			t.Errorf("%s.$ref %q points to undefined $defs/%s", path, ref, target)
		}
	})
	if schemaRefs == 0 {
		t.Fatalf("expected $ref entries in schema.json")
	}

	methodRefs := 0
	walkJSON(methodsDoc, "methods", func(path string, obj map[string]any) {
		ref, ok := obj["$ref"].(string)
		if !ok {
			return
		}
		methodRefs++
		const prefix = "schema.json#/$defs/"
		if !strings.HasPrefix(ref, prefix) {
			t.Errorf("%s.$ref %q must start with %q", path, ref, prefix)
			return
		}
		target := strings.TrimPrefix(ref, prefix)
		if _, exists := defs[target]; !exists {
			t.Errorf("%s.$ref %q points to undefined schema.json#/$defs/%s", path, ref, target)
		}
	})
	if methodRefs == 0 {
		t.Fatalf("expected schema.json#/$defs/ $ref entries in methods.json")
	}
}

func TestSchemaEnumsMatchValidatePackage1To1(t *testing.T) {
	schemaDoc := loadSchemaDoc(t)
	defs, ok := schemaDoc["$defs"].(map[string]any)
	if !ok {
		t.Fatalf("schema.json missing $defs")
	}

	stringEnums := map[string][]string{
		"BuiltinDriverId":           BuiltinDriverIds,
		"SurfaceId":                 SurfaceIds,
		"Ownership":                 Ownerships,
		"SessionStatus":             SessionStatuses,
		"TurnStatus":                TurnStatuses,
		"BlockedKind":               BlockedKinds,
		"SteeringCapability":        SteeringCapabilities,
		"InboundPushCapability":     InboundPushCapabilities,
		"OutputSchemaCapability":    OutputSchemaCapabilities,
		"LifecycleCapability":       LifecycleCapabilities,
		"TranscriptCapability":      TranscriptCapabilities,
		"SteerStrategy":             SteerStrategies,
		"SteerDeliveryStatus":       SteerDeliveryStatuses,
		"WorkspaceMode":             WorkspaceModes,
		"CleanupPolicy":             CleanupPolicies,
		"AdoptConflictPolicy":       AdoptConflictPolicies,
		"AdoptResultMode":           AdoptResultModes,
		"ContextMode":               ContextModes,
		"SubstrateKind":             SubstrateKinds,
		"MessageDeliveryCapability": MessageDeliveryCapabilities,
		"MessageDeliveryPolicy":     MessageDeliveryPolicies,
		"MessageDeliveryActual":     MessageDeliveryActuals,
		"MessageLifecycleState":     MessageLifecycleStates,
		"WatchDeliveryChannel":      WatchDeliveryChannels,
		"TurnScope":                 TurnScopes,
		"WaitUntil":                 WaitUntils,
		"WaitAction":                WaitActions,
		"EvidenceFreshness":         EvidenceFreshnesses,
		"WakeupCapability":          WakeupCapabilities,
		"SubscriptionStatus":        SubscriptionStatuses,
		"LifecycleEventKind":        LifecycleEventKinds,
		"WatchEventCategory":        WatchEventCategories,
		"TaskOutcome":               TaskOutcomes,
		"ObservationMode":           ObservationModes,
		"WatchDeliveryState":        WatchDeliveryStates,
		"ReadView":                  ReadViews,
		"SendMode":                  SendModes,
		"OutputFormat":              OutputFormats,
		"WaitAggregateMode":         WaitAggregateModes,
		"FailurePolicy":             FailurePolicies,
		"TaskAction":                TaskActions,
		"TaskStatus":                TaskStatuses,
		"SourceKind":                SourceKinds,
		"EventRole":                 EventRoles,
		"EventKind":                 EventKinds,
		"TurnNotificationKind":      TurnNotificationKinds,
		"OSC7501State":              OSC7501States,
	}

	// Verify every string enum in our expected map matches schema.json 1:1.
	for defName, goSlice := range stringEnums {
		rawDef, exists := defs[defName]
		if !exists {
			t.Errorf("schema.json missing $defs/%s", defName)
			continue
		}
		defMap, ok := rawDef.(map[string]any)
		if !ok {
			t.Errorf("$defs/%s is not an object", defName)
			continue
		}
		rawEnum, ok := defMap["enum"].([]any)
		if !ok {
			t.Errorf("$defs/%s missing enum array", defName)
			continue
		}
		schemaSlice := make([]string, len(rawEnum))
		for i, item := range rawEnum {
			s, ok := item.(string)
			if !ok {
				t.Errorf("$defs/%s enum[%d] is not a string: %T", defName, i, item)
				continue
			}
			schemaSlice[i] = s
		}
		if !slices.Equal(schemaSlice, goSlice) {
			t.Errorf("$defs/%s enum drift:\n  schema:   %v\n  validate: %v", defName, schemaSlice, goSlice)
		}
	}

	// Verify ErrorCode integer enum matches ErrorCodes 1:1.
	errDef, ok := defs["ErrorCode"].(map[string]any)
	if !ok {
		t.Fatalf("schema.json missing $defs/ErrorCode")
	}
	rawCodes, ok := errDef["enum"].([]any)
	if !ok {
		t.Fatalf("$defs/ErrorCode missing enum array")
	}
	schemaCodes := make([]int, len(rawCodes))
	for i, item := range rawCodes {
		f, ok := item.(float64)
		if !ok {
			t.Fatalf("$defs/ErrorCode enum[%d] is not numeric: %T", i, item)
		}
		schemaCodes[i] = int(f)
	}
	if !slices.Equal(schemaCodes, ErrorCodes) {
		t.Errorf("$defs/ErrorCode enum drift:\n  schema:   %v\n  validate: %v", schemaCodes, ErrorCodes)
	}

	// Reverse check: ensure NO top-level enum in schema.json $defs was omitted from this sync test.
	for defName, rawDef := range defs {
		defMap, ok := rawDef.(map[string]any)
		if !ok {
			continue
		}
		if _, hasEnum := defMap["enum"]; !hasEnum {
			continue
		}
		if defName == "ErrorCode" {
			continue
		}
		if _, covered := stringEnums[defName]; !covered {
			t.Errorf("schema.json $defs/%s defines an enum not synced in validate package / contract_sync_test.go", defName)
		}
	}
}

func TestMethodsCatalogContractInvariants(t *testing.T) {
	methodsDoc := loadMethodsDoc(t)
	if methodsDoc["protocol"] != "LAP" || methodsDoc["version"] != spec.ProtocolVersion {
		t.Fatalf("unexpected protocol/version: %v / %v", methodsDoc["protocol"], methodsDoc["version"])
	}
	methods, ok := methodsDoc["methods"].([]any)
	if !ok || len(methods) < 25 {
		t.Fatalf("expected full methods array, got %T len=%d", methodsDoc["methods"], len(methods))
	}

	byName := map[string]map[string]any{}
	for _, raw := range methods {
		m, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("method entry is not an object: %T", raw)
		}
		name, _ := m["method"].(string)
		if name == "" {
			t.Fatalf("method entry missing method name")
		}
		byName[name] = m

		// Ensure every param value is a structured descriptor object (not a legacy raw string).
		if params, ok := m["params"].(map[string]any); ok {
			for pName, pVal := range params {
				if _, isObj := pVal.(map[string]any); !isObj {
					t.Errorf("method %s param %q must be a structured descriptor object, got %T", name, pName, pVal)
				}
			}
		} else {
			t.Errorf("method %s missing params object", name)
		}
	}

	// Conformance Check 3: turn.steer must expose expectedTurnId in params.
	steer, ok := byName["turn.steer"]
	if !ok {
		t.Fatalf("missing turn.steer method")
	}
	steerParams := steer["params"].(map[string]any)
	if _, hasExpected := steerParams["expectedTurnId"]; !hasExpected {
		t.Errorf("turn.steer params missing expectedTurnId key")
	}

	// Verify message.send alignment.
	msgSend, ok := byName["message.send"]
	if !ok {
		t.Fatalf("missing message.send method")
	}
	msgResult := msgSend["result"].(map[string]any)
	delivActual := msgResult["deliveryActual"].(map[string]any)
	gotActual := make([]string, 0)
	for _, x := range delivActual["enum"].([]any) {
		gotActual = append(gotActual, x.(string))
	}
	if !slices.Equal(gotActual, MessageDeliveryActuals) {
		t.Errorf("message.send result.deliveryActual enum = %v, want %v", gotActual, MessageDeliveryActuals)
	}

	// Verify session.adopt alignment.
	adopt, ok := byName["session.adopt"]
	if !ok {
		t.Fatalf("missing session.adopt method")
	}
	adoptResult := adopt["result"].(map[string]any)
	adoptMode := adoptResult["mode"].(map[string]any)
	gotModes := make([]string, 0)
	for _, x := range adoptMode["enum"].([]any) {
		gotModes = append(gotModes, x.(string))
	}
	if !slices.Equal(gotModes, AdoptResultModes) {
		t.Errorf("session.adopt result.mode enum = %v, want %v", gotModes, AdoptResultModes)
	}
}
