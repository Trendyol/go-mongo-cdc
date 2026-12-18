package message

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const maxBSONDepth = 100

var (
	errBSONTruncated    = errors.New("bson document truncated")
	errBSONInvalidLen   = errors.New("invalid bson document length")
	errBSONMissingEOD   = errors.New("bson document missing trailing null terminator")
	errBSONInvalidKey   = errors.New("bson element missing key terminator")
	errBSONInvalidBool  = errors.New("invalid bson boolean byte")
	errBSONInvalidStr   = errors.New("invalid bson string length or terminator")
	errBSONDepthLimit   = errors.New("bson maximum nesting depth exceeded")
	errBSONUnknownType  = errors.New("unknown bson element type")
	errBSONNilTarget    = errors.New("decode target must be non-nil")
	errBSONTypeMismatch = errors.New("unexpected bson value type")
)

// UnmarshalDocument decodes a raw BSON document into dst without reflection or bufio allocations.
// Nested embedded documents decode to bson.D and arrays decode to bson.A, matching mongo-driver/v2 defaults.
func UnmarshalDocument(raw []byte, dst *bson.M) error {
	if dst == nil {
		return errBSONNilTarget
	}
	m, err := decodeDocumentM(raw, 0)
	if err != nil {
		return err
	}
	*dst = m
	return nil
}

// UnmarshalBSON decodes a raw MongoDB change stream event directly into e without reflection or bufio allocations.
func (e *ChangeEvent) UnmarshalBSON(raw []byte) error {
	if e == nil {
		return errBSONNilTarget
	}
	*e = ChangeEvent{}

	if err := validateDocumentBounds(raw); err != nil {
		return err
	}

	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		keyStart := pos
		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return errBSONInvalidKey
		}
		keyBytes := raw[keyStart : pos+rel]
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return err
		}
		valRaw := raw[valStart:nextPos]
		pos = nextPos

		if err := decodeChangeEventField(e, keyBytes, typ, valRaw); err != nil {
			return err
		}
	}

	return nil
}

func decodeChangeEventField(e *ChangeEvent, keyBytes []byte, typ bson.Type, valRaw []byte) error {
	if typ == bson.TypeNull {
		return nil
	}
	switch string(keyBytes) {
	case "operationType":
		if typ != bson.TypeString {
			return fmt.Errorf("operationType: %w (%s)", errBSONTypeMismatch, typ)
		}
		s, err := decodeStringBytes(valRaw)
		if err != nil {
			return err
		}
		e.OperationType = internOperationType(s)
	case "clusterTime":
		if typ != bson.TypeTimestamp {
			return fmt.Errorf("clusterTime: %w (%s)", errBSONTypeMismatch, typ)
		}
		ts, err := decodeTimestamp(valRaw)
		if err != nil {
			return err
		}
		e.ClusterTime = ts
	case "ns":
		if typ != bson.TypeEmbeddedDocument {
			return fmt.Errorf("ns: %w (%s)", errBSONTypeMismatch, typ)
		}
		return decodeNamespace(valRaw, &e.Namespace)
	case "documentKey":
		if typ != bson.TypeEmbeddedDocument {
			return fmt.Errorf("documentKey: %w (%s)", errBSONTypeMismatch, typ)
		}
		return decodeDocumentKey(valRaw, &e.DocumentKey)
	case "fullDocument":
		if typ != bson.TypeEmbeddedDocument {
			return fmt.Errorf("fullDocument: %w (%s)", errBSONTypeMismatch, typ)
		}
		doc, err := decodeDocumentM(valRaw, 1)
		if err != nil {
			return err
		}
		e.FullDocument = doc
	case "updateDescription":
		if typ != bson.TypeEmbeddedDocument {
			return fmt.Errorf("updateDescription: %w (%s)", errBSONTypeMismatch, typ)
		}
		ud, err := decodeUpdateDescription(valRaw)
		if err != nil {
			return err
		}
		e.UpdateDescription = ud
	}
	return nil
}

func internOperationType(raw []byte) string {
	switch string(raw) {
	case "insert":
		return string(OperationInsert)
	case "update":
		return string(OperationUpdate)
	case "delete":
		return string(OperationDelete)
	case "replace":
		return string(OperationReplace)
	default:
		return string(raw)
	}
}

func decodeNamespace(raw []byte, ns *Namespace) error {
	if err := validateDocumentBounds(raw); err != nil {
		return err
	}
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		keyStart := pos
		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return errBSONInvalidKey
		}
		keyBytes := raw[keyStart : pos+rel]
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return err
		}
		valRaw := raw[valStart:nextPos]
		pos = nextPos

		switch string(keyBytes) {
		case "db":
			if typ == bson.TypeString {
				s, err := decodeStringBytes(valRaw)
				if err != nil {
					return err
				}
				ns.Database = string(s)
			}
		case "coll":
			if typ == bson.TypeString {
				s, err := decodeStringBytes(valRaw)
				if err != nil {
					return err
				}
				ns.Collection = string(s)
			}
		}
	}
	return nil
}

func decodeDocumentKey(raw []byte, dk *DocumentKey) error {
	if err := validateDocumentBounds(raw); err != nil {
		return err
	}
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		keyStart := pos
		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return errBSONInvalidKey
		}
		keyBytes := raw[keyStart : pos+rel]
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return err
		}
		valRaw := raw[valStart:nextPos]
		pos = nextPos

		if string(keyBytes) == "_id" {
			v, err := decodeValue(typ, valRaw, 1)
			if err != nil {
				return err
			}
			dk.ID = v
		}
	}
	return nil
}

func decodeUpdateDescription(raw []byte) (*UpdateDescription, error) {
	if err := validateDocumentBounds(raw); err != nil {
		return nil, err
	}
	ud := &UpdateDescription{}
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		keyStart := pos
		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return nil, errBSONInvalidKey
		}
		keyBytes := raw[keyStart : pos+rel]
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return nil, err
		}
		valRaw := raw[valStart:nextPos]
		pos = nextPos

		switch string(keyBytes) {
		case "updatedFields":
			if typ == bson.TypeEmbeddedDocument {
				m, err := decodeDocumentM(valRaw, 2)
				if err != nil {
					return nil, err
				}
				ud.UpdatedFields = m
			}
		case "removedFields":
			if typ == bson.TypeArray {
				fields, err := decodeStringArray(valRaw)
				if err != nil {
					return nil, err
				}
				ud.RemovedFields = fields
			}
		case "truncatedArrays":
			if typ == bson.TypeArray {
				arr, err := decodeDocumentMArray(valRaw, 2)
				if err != nil {
					return nil, err
				}
				ud.TruncatedArrays = arr
			}
		}
	}
	return ud, nil
}

func decodeStringArray(raw []byte) ([]string, error) {
	if err := validateDocumentBounds(raw); err != nil {
		return nil, err
	}
	out := make([]string, 0, 4)
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return nil, errBSONInvalidKey
		}
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return nil, err
		}
		valRaw := raw[valStart:nextPos]
		pos = nextPos

		if typ != bson.TypeString {
			return nil, fmt.Errorf("removedFields element: %w (%s)", errBSONTypeMismatch, typ)
		}
		s, err := decodeStringBytes(valRaw)
		if err != nil {
			return nil, err
		}
		out = append(out, string(s))
	}
	return out, nil
}

func decodeDocumentMArray(raw []byte, depth int) ([]bson.M, error) {
	if depth > maxBSONDepth {
		return nil, errBSONDepthLimit
	}
	if err := validateDocumentBounds(raw); err != nil {
		return nil, err
	}
	out := make([]bson.M, 0, 2)
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return nil, errBSONInvalidKey
		}
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return nil, err
		}
		valRaw := raw[valStart:nextPos]
		pos = nextPos

		if typ != bson.TypeEmbeddedDocument {
			return nil, fmt.Errorf("truncatedArrays element: %w (%s)", errBSONTypeMismatch, typ)
		}
		m, err := decodeDocumentM(valRaw, depth+1)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func validateDocumentBounds(raw []byte) error {
	if len(raw) < 5 {
		return errBSONTruncated
	}
	docLen := int(int32(binary.LittleEndian.Uint32(raw[:4])))
	if docLen < 5 || docLen != len(raw) {
		return errBSONInvalidLen
	}
	if raw[docLen-1] != 0 {
		return errBSONMissingEOD
	}
	return nil
}

func decodeDocumentM(raw []byte, depth int) (bson.M, error) {
	if depth > maxBSONDepth {
		return nil, errBSONDepthLimit
	}
	if err := validateDocumentBounds(raw); err != nil {
		return nil, err
	}

	m := make(bson.M, 8)
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		keyStart := pos
		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return nil, errBSONInvalidKey
		}
		key := string(raw[keyStart : pos+rel])
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return nil, err
		}
		v, err := decodeValue(typ, raw[valStart:nextPos], depth+1)
		if err != nil {
			return nil, err
		}
		m[key] = v
		pos = nextPos
	}
	return m, nil
}

func decodeDocumentD(raw []byte, depth int) (bson.D, error) {
	if depth > maxBSONDepth {
		return nil, errBSONDepthLimit
	}
	if err := validateDocumentBounds(raw); err != nil {
		return nil, err
	}

	d := make(bson.D, 0, 4)
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		keyStart := pos
		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return nil, errBSONInvalidKey
		}
		key := string(raw[keyStart : pos+rel])
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return nil, err
		}
		v, err := decodeValue(typ, raw[valStart:nextPos], depth+1)
		if err != nil {
			return nil, err
		}
		d = append(d, bson.E{Key: key, Value: v})
		pos = nextPos
	}
	return d, nil
}

func decodeArray(raw []byte, depth int) (bson.A, error) {
	if depth > maxBSONDepth {
		return nil, errBSONDepthLimit
	}
	if err := validateDocumentBounds(raw); err != nil {
		return nil, err
	}

	a := make(bson.A, 0, 4)
	pos := 4
	end := len(raw) - 1
	for pos < end {
		typ := bson.Type(raw[pos])
		pos++

		rel := bytes.IndexByte(raw[pos:end], 0)
		if rel < 0 {
			return nil, errBSONInvalidKey
		}
		pos += rel + 1

		valStart := pos
		nextPos, err := skipValue(typ, raw, pos, end)
		if err != nil {
			return nil, err
		}
		v, err := decodeValue(typ, raw[valStart:nextPos], depth+1)
		if err != nil {
			return nil, err
		}
		a = append(a, v)
		pos = nextPos
	}
	return a, nil
}

func decodeValue(typ bson.Type, valRaw []byte, depth int) (any, error) {
	switch typ {
	case bson.TypeString:
		s, err := decodeStringBytes(valRaw)
		if err != nil {
			return nil, err
		}
		return string(s), nil

	case bson.TypeInt32:
		if len(valRaw) < 4 {
			return nil, errBSONTruncated
		}
		return int32(binary.LittleEndian.Uint32(valRaw[:4])), nil

	case bson.TypeInt64:
		if len(valRaw) < 8 {
			return nil, errBSONTruncated
		}
		return int64(binary.LittleEndian.Uint64(valRaw[:8])), nil

	case bson.TypeDouble:
		if len(valRaw) < 8 {
			return nil, errBSONTruncated
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(valRaw[:8])), nil

	case bson.TypeBoolean:
		return decodeBool(valRaw)

	case bson.TypeObjectID:
		if len(valRaw) < 12 {
			return nil, errBSONTruncated
		}
		var oid bson.ObjectID
		copy(oid[:], valRaw[:12])
		return oid, nil

	case bson.TypeDateTime:
		if len(valRaw) < 8 {
			return nil, errBSONTruncated
		}
		return bson.DateTime(int64(binary.LittleEndian.Uint64(valRaw[:8]))), nil

	case bson.TypeTimestamp:
		return decodeTimestamp(valRaw)

	case bson.TypeNull:
		return nil, nil

	case bson.TypeEmbeddedDocument:
		return decodeDocumentD(valRaw, depth)

	case bson.TypeArray:
		return decodeArray(valRaw, depth)

	default:
		return decodeExtendedValue(typ, valRaw)
	}
}

func decodeExtendedValue(typ bson.Type, valRaw []byte) (any, error) {
	switch typ {
	case bson.TypeBinary:
		if len(valRaw) < 5 {
			return nil, errBSONTruncated
		}
		if valRaw[4] != bson.TypeBinaryBinaryOld {
			data := make([]byte, len(valRaw)-5)
			copy(data, valRaw[5:])
			return bson.Binary{Subtype: valRaw[4], Data: data}, nil
		}
		return fallbackUnmarshalValue(typ, valRaw)

	case bson.TypeDecimal128:
		if len(valRaw) < 16 {
			return nil, errBSONTruncated
		}
		low := binary.LittleEndian.Uint64(valRaw[:8])
		high := binary.LittleEndian.Uint64(valRaw[8:16])
		return bson.NewDecimal128(high, low), nil

	case bson.TypeUndefined:
		return bson.Undefined{}, nil

	case bson.TypeMinKey:
		return bson.MinKey{}, nil

	case bson.TypeMaxKey:
		return bson.MaxKey{}, nil

	case bson.TypeJavaScript:
		s, err := decodeStringBytes(valRaw)
		if err != nil {
			return nil, err
		}
		return bson.JavaScript(s), nil

	case bson.TypeSymbol:
		s, err := decodeStringBytes(valRaw)
		if err != nil {
			return nil, err
		}
		return bson.Symbol(s), nil

	case bson.TypeRegex:
		idx := bytes.IndexByte(valRaw, 0)
		if idx < 0 || idx+1 >= len(valRaw) || valRaw[len(valRaw)-1] != 0 {
			return nil, errBSONInvalidStr
		}
		return bson.Regex{
			Pattern: string(valRaw[:idx]),
			Options: string(valRaw[idx+1 : len(valRaw)-1]),
		}, nil

	case bson.TypeDBPointer, bson.TypeCodeWithScope:
		return fallbackUnmarshalValue(typ, valRaw)

	default:
		return nil, fmt.Errorf("%w: 0x%02x", errBSONUnknownType, byte(typ))
	}
}

func fallbackUnmarshalValue(typ bson.Type, valRaw []byte) (any, error) {
	var out any
	rv := bson.RawValue{Type: typ, Value: valRaw}
	if err := rv.Unmarshal(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeBool(valRaw []byte) (bool, error) {
	if len(valRaw) < 1 {
		return false, errBSONTruncated
	}
	switch valRaw[0] {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, errBSONInvalidBool
	}
}

func decodeTimestamp(valRaw []byte) (bson.Timestamp, error) {
	if len(valRaw) < 8 {
		return bson.Timestamp{}, errBSONTruncated
	}
	return bson.Timestamp{
		I: binary.LittleEndian.Uint32(valRaw[:4]),
		T: binary.LittleEndian.Uint32(valRaw[4:8]),
	}, nil
}

func decodeStringBytes(valRaw []byte) ([]byte, error) {
	if len(valRaw) < 5 {
		return nil, errBSONInvalidStr
	}
	n := int(int32(binary.LittleEndian.Uint32(valRaw[:4])))
	if n < 1 || 4+n != len(valRaw) || valRaw[len(valRaw)-1] != 0 {
		return nil, errBSONInvalidStr
	}
	return valRaw[4 : len(valRaw)-1], nil
}

func fixedBSONSize(typ bson.Type) (int, bool) {
	switch typ {
	case bson.TypeNull, bson.TypeUndefined, bson.TypeMinKey, bson.TypeMaxKey:
		return 0, true
	case bson.TypeBoolean:
		return 1, true
	case bson.TypeInt32:
		return 4, true
	case bson.TypeDouble, bson.TypeDateTime, bson.TypeTimestamp, bson.TypeInt64:
		return 8, true
	case bson.TypeObjectID:
		return 12, true
	case bson.TypeDecimal128:
		return 16, true
	default:
		return 0, false
	}
}

func skipValue(typ bson.Type, raw []byte, pos, end int) (int, error) {
	if size, ok := fixedBSONSize(typ); ok {
		if pos+size > end {
			return 0, errBSONTruncated
		}
		return pos + size, nil
	}
	return skipVarValue(typ, raw, pos, end)
}

func skipVarValue(typ bson.Type, raw []byte, pos, end int) (int, error) {
	switch typ {
	case bson.TypeString, bson.TypeJavaScript, bson.TypeSymbol:
		if pos+4 > end {
			return 0, errBSONTruncated
		}
		n := int(int32(binary.LittleEndian.Uint32(raw[pos : pos+4])))
		if n < 1 || pos+4+n > end {
			return 0, errBSONInvalidStr
		}
		return pos + 4 + n, nil

	case bson.TypeEmbeddedDocument, bson.TypeArray, bson.TypeCodeWithScope:
		if pos+4 > end {
			return 0, errBSONTruncated
		}
		n := int(int32(binary.LittleEndian.Uint32(raw[pos : pos+4])))
		if n < 5 || pos+n > end {
			return 0, errBSONInvalidLen
		}
		return pos + n, nil

	case bson.TypeBinary:
		if pos+5 > end {
			return 0, errBSONTruncated
		}
		n := int(int32(binary.LittleEndian.Uint32(raw[pos : pos+4])))
		if n < 0 || pos+5+n > end {
			return 0, errBSONTruncated
		}
		return pos + 5 + n, nil

	case bson.TypeRegex:
		rel1 := bytes.IndexByte(raw[pos:end], 0)
		if rel1 < 0 {
			return 0, errBSONTruncated
		}
		next := pos + rel1 + 1
		rel2 := bytes.IndexByte(raw[next:end], 0)
		if rel2 < 0 {
			return 0, errBSONTruncated
		}
		return next + rel2 + 1, nil

	case bson.TypeDBPointer:
		if pos+4 > end {
			return 0, errBSONTruncated
		}
		n := int(int32(binary.LittleEndian.Uint32(raw[pos : pos+4])))
		if n < 1 || pos+4+n+12 > end {
			return 0, errBSONTruncated
		}
		return pos + 4 + n + 12, nil

	default:
		return 0, fmt.Errorf("%w: 0x%02x", errBSONUnknownType, byte(typ))
	}
}
