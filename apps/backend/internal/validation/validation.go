// Package validation binds and checks request bodies.
package validation

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"

	"github.com/go-playground/validator/v10"
	"github.com/labstack/echo/v5"

	"durable-agent-workflows/apps/backend/internal/errs"
)

// Validatable is a request that can check itself.
type Validatable interface{ Validate() error }

// FieldErrors is a list of problems found by a custom Validate method.
type FieldErrors []errs.FieldError

func (FieldErrors) Error() string { return "validation failed" }

var structs = newValidator() //nolint:gochecknoglobals // the validator caches struct metadata and is safe to share

func newValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(f reflect.StructField) string {
		for _, tag := range []string{"json", "query", "param"} {
			if name, _, _ := strings.Cut(f.Tag.Get(tag), ","); name != "" && name != "-" {
				return name
			}
		}
		return f.Name
	})
	return v
}

// Struct checks validate tags.
func Struct(v any) error { return structs.Struct(v) }

// BindAndValidate fills payload from the request and checks it. It never panics on malformed input.
func BindAndValidate(c *echo.Context, payload Validatable) error {
	if err := c.Bind(payload); err != nil {
		return bindError(err)
	}
	if err := payload.Validate(); err != nil {
		return errs.NewBadRequestError("Validation failed", true, nil, fieldErrors(err), nil)
	}
	return nil
}

func bindError(err error) error {
	switch echo.StatusCode(err) {
	case http.StatusRequestEntityTooLarge:
		return &errs.HTTPError{Code: "REQUEST_TOO_LARGE", Message: "The request body is too large", Status: http.StatusRequestEntityTooLarge}
	case http.StatusUnsupportedMediaType:
		return &errs.HTTPError{Code: "UNSUPPORTED_MEDIA_TYPE", Message: "Send the body as application/json", Status: http.StatusUnsupportedMediaType}
	}
	var binding *echo.BindingError
	if errors.As(err, &binding) {
		fields := []errs.FieldError{{Field: binding.Field, Error: "has the wrong type"}}
		return errs.NewBadRequestError("The request could not be read", true, nil, fields, nil)
	}
	return errs.NewBadRequestError("The request could not be read", true, nil, nil, nil)
}

func fieldErrors(err error) []errs.FieldError {
	var custom FieldErrors
	if errors.As(err, &custom) {
		return custom
	}
	var tags validator.ValidationErrors
	if !errors.As(err, &tags) {
		return []errs.FieldError{{Field: "", Error: err.Error()}}
	}
	out := make([]errs.FieldError, 0, len(tags))
	for _, e := range tags {
		out = append(out, errs.FieldError{Field: e.Field(), Error: describe(e)})
	}
	return out
}

func describe(e validator.FieldError) string {
	unit := ""
	if e.Kind() == reflect.String {
		unit = " characters"
	}
	switch e.Tag() {
	case "required":
		return "is required"
	case "min":
		return fmt.Sprintf("must be at least %s%s", e.Param(), unit)
	case "max":
		return fmt.Sprintf("must be at most %s%s", e.Param(), unit)
	case "oneof":
		return "must be one of: " + e.Param()
	case "uuid":
		return "must be a UUID"
	}
	return "is invalid"
}
