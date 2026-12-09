package settlement

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"regexp"
	"strings"
)

// RejectCode is the stable, machine-readable reason a document was
// rejected. The codes never change between pushes, so upstream retries
// of the same bad document observe the same result.
type RejectCode string

const (
	// RejectMalformedJSON means the bytes are not a valid JSON document
	// or contain trailing data.
	RejectMalformedJSON RejectCode = "MALFORMED_JSON"

	// RejectFieldType means a column value cannot be decoded into its
	// declared Go type (for example a string in amount_cents).
	RejectFieldType RejectCode = "FIELD_TYPE"

	// RejectValidation means the document decoded but violated a
	// gateway business rule.
	RejectValidation RejectCode = "VALIDATION"
)

// Sentinel errors allow callers to use errors.Is against the rejection
// class without depending on the concrete *RejectError value.
var (
	ErrMalformedJSON = errors.New("settlement: malformed JSON document")
	ErrFieldType     = errors.New("settlement: column type mismatch")
	ErrValidation    = errors.New("settlement: order failed business validation")
)

// RejectError describes why one order was refused. It is a value-ish
// error: two rejections of the same bytes compare equal on Code, Field
// and Reason.
type RejectError struct {
	Code   RejectCode
	Field  string
	Reason string
	Cause  error
}

// NewValidationError builds a business-rule rejection.
func NewValidationError(field string, reason string) *RejectError {
	return &RejectError{Code: RejectValidation, Field: field, Reason: reason}
}

// Error implements error.
func (e *RejectError) Error() string {
	var builder strings.Builder
	builder.WriteString("settlement: order rejected")
	if e.Code != "" {
		builder.WriteString(" [")
		builder.WriteString(string(e.Code))
		builder.WriteString("]")
	}
	if e.Field != "" {
		builder.WriteString(" field=")
		builder.WriteString(e.Field)
	}
	if e.Reason != "" {
		builder.WriteString(": ")
		builder.WriteString(e.Reason)
	}
	if e.Cause != nil {
		builder.WriteString(": ")
		builder.WriteString(e.Cause.Error())
	}
	return builder.String()
}

// Unwrap returns the underlying decoder error, if any.
func (e *RejectError) Unwrap() error {
	return e.Cause
}

// Is maps the stable RejectCode to the package sentinel errors.
func (e *RejectError) Is(target error) bool {
	switch target {
	case ErrMalformedJSON:
		return e.Code == RejectMalformedJSON
	case ErrFieldType:
		return e.Code == RejectFieldType
	case ErrValidation:
		return e.Code == RejectValidation
	default:
		return false
	}
}

// SameRejection reports whether two rejections are the same outcome for
// retry/dedup purposes. The wrapped raw error text is included because
// it is deterministic for identical input bytes.
func SameRejection(a, b *RejectError) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Code == b.Code && a.Field == b.Field && a.Reason == b.Reason
}

// PayloadFingerprint returns the deterministic SHA-256 fingerprint of
// the raw pushed bytes. It can be used for rejection logs and retry
// correlation; it is not part of the hot decode path.
func PayloadFingerprint(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// fieldLocationRE matches the "Type.GoField:" wrapper that jsoniter and
// this package add around a failing field decoder.
var fieldLocationRE = regexp.MustCompile(`\.([A-Z][A-Za-z0-9_]*):`)

// fieldTagIndex maps exported Go field names to their JSON wire names
// for the Order schema.
func fieldTagIndex(orderType reflect.Type) map[string]string {
	index := make(map[string]string, orderType.NumField())
	for i := 0; i < orderType.NumField(); i++ {
		field := orderType.Field(i)
		name := field.Name
		if tag := field.Tag.Get("json"); tag != "" {
			if wire := strings.Split(tag, ",")[0]; wire != "" && wire != "-" {
				name = wire
			}
		}
		index[field.Name] = name
	}
	return index
}

// classifyDecodeError turns a raw jsoniter/encoding error into the
// stable rejection shape. jsoniter reports the first error it hit and
// wraps it with the struct and field names, so the offending column is
// recoverable without changing the decoder.
func classifyDecodeError(err error, jsonNameByGoName map[string]string) *RejectError {
	message := err.Error()
	field := locateField(message, jsonNameByGoName)
	code := RejectMalformedJSON
	lower := strings.ToLower(message)
	if isFieldTypeFailure(lower) {
		code = RejectFieldType
	}
	return &RejectError{
		Code:   code,
		Field:  field,
		Reason: message,
		Cause:  err,
	}
}

func isFieldTypeFailure(lowerMessage string) bool {
	markers := []string{
		"readuint64",
		"readint64",
		"readfloat",
		"unexpected character",
		"cannot unmarshal",
		`expect ", but found`,
		"overflow",
		"type mismatch",
	}
	for _, marker := range markers {
		if strings.Contains(lowerMessage, marker) {
			return true
		}
	}
	return false
}

func locateField(message string, jsonNameByGoName map[string]string) string {
	matches := fieldLocationRE.FindAllStringSubmatch(message, -1)
	for _, match := range matches {
		goName := match[1]
		if wire, ok := jsonNameByGoName[goName]; ok {
			return wire
		}
	}
	return ""
}
