package awss3

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

func wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}

	kind := objectstore.ErrorUnknown
	code := ""
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		kind = objectstore.ErrorCancelled
	default:
		var apiError smithy.APIError
		if errors.As(err, &apiError) {
			code = apiError.ErrorCode()
			kind = classifyAWSCode(code)
		}
		if kind == objectstore.ErrorUnknown {
			var responseError *smithyhttp.ResponseError
			if errors.As(err, &responseError) {
				kind = classifyHTTPStatus(responseError.HTTPStatusCode())
			}
		}
	}

	return &objectstore.BackendError{
		Operation: operation,
		Kind:      kind,
		Code:      code,
		Err:       err,
	}
}

func classifyAWSCode(code string) objectstore.ErrorKind {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "nosuchkey", "nosuchbucket", "notfound", "nosuchupload":
		return objectstore.ErrorNotFound
	case "accessdenied", "invalidaccesskeyid", "signaturedoesnotmatch", "expiredtoken", "tokenrefreshrequired":
		return objectstore.ErrorPermissionDenied
	case "slowdown", "throttling", "throttlingexception", "requestlimitexceeded", "toomanyrequests":
		return objectstore.ErrorThrottled
	case "operationaborted", "conditionalrequestconflict", "preconditionfailed":
		return objectstore.ErrorConflict
	case "invalidargument", "invalidrequest", "invalidpart", "invalidpartorder", "entitytoosmall", "entitytoolarge":
		return objectstore.ErrorInvalidRequest
	case "internalerror", "serviceunavailable", "requesttimeout":
		return objectstore.ErrorTemporary
	default:
		return objectstore.ErrorUnknown
	}
}

func classifyHTTPStatus(status int) objectstore.ErrorKind {
	switch {
	case status == http.StatusNotFound:
		return objectstore.ErrorNotFound
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return objectstore.ErrorPermissionDenied
	case status == http.StatusTooManyRequests:
		return objectstore.ErrorThrottled
	case status == http.StatusConflict || status == http.StatusPreconditionFailed:
		return objectstore.ErrorConflict
	case status == http.StatusBadRequest:
		return objectstore.ErrorInvalidRequest
	case status == http.StatusRequestTimeout || status >= http.StatusInternalServerError:
		return objectstore.ErrorTemporary
	default:
		return objectstore.ErrorUnknown
	}
}
