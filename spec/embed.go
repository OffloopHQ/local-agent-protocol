package spec

import "embed"

// ProtocolVersion is the current LAP wire specification revision embedded in this binary.
const ProtocolVersion = "0.1"

//go:embed v0.1/schema.json
var SchemaV01JSON []byte

//go:embed v0.1/methods.json
var MethodsV01JSON []byte

//go:embed v0.1/migrations/*.sql
var MigrationsFS embed.FS
