package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
)

// Keep targets and arbitrary upstream/transport text out of command errors while
// preserving the concrete cause for cancellation and independent Close failures.
type managedLogsClientError struct {
	message string
	cause   error
}

func (e *managedLogsClientError) Error() string { return e.message }
func (e *managedLogsClientError) Unwrap() error { return e.cause }

func runManagedLogsCommand(ctx context.Context, client *controllerclient.Client, args []string, out io.Writer) (handled bool, resultErr error) {
	if len(args) == 0 || args[0] != "managed-logs" {
		return false, nil
	}
	if len(args) != 2 || args[1] == "" || len(args[1]) > 256 || strings.ContainsAny(args[1], "/\x00\r\n") {
		return true, errors.New("managed-logs requires one bounded managed session ID path segment")
	}
	id := args[1]
	// Only this explicit log read needs a longer client lifetime than the normal
	// ten-second metadata operations. Leave the shared TLS client unchanged.
	limit := controller.ManagedLogTimeout + 10*time.Second
	run, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	request, err := http.NewRequestWithContext(run, http.MethodGet, client.URL+"/v1/managed-sessions/"+url.PathEscape(id)+"/logs", nil)
	if err != nil {
		return true, &managedLogsClientError{"managed log request invalid", err}
	}
	request.Header.Set("Accept", "application/x-ndjson")
	httpClient := *client.HTTP
	httpClient.Timeout = limit
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	httpClient.Jar = nil
	response, err := httpClient.Do(request)
	if err != nil {
		return true, &managedLogsClientError{"managed log request failed", err}
	}
	// Cancellation owns and joins the body Close too; a custom slow body must
	// not keep the command alive after its request is canceled.
	closed := make(chan struct{})
	var closeErr error
	stopClose := context.AfterFunc(run, func() {
		closeErr = response.Body.Close()
		close(closed)
	})
	defer func() {
		if stopClose() {
			closeErr = response.Body.Close()
		} else {
			<-closed
		}
		if closeErr != nil {
			resultErr = errors.Join(resultErr, &managedLogsClientError{"managed log response close failed", closeErr})
		}
	}()
	if response.StatusCode != http.StatusOK {
		// The status is useful; an arbitrary error body is not a safe log event.
		return true, &controllerclient.HTTPError{Status: response.StatusCode, Body: "managed logs unavailable"}
	}
	contentType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || contentType != "application/x-ndjson" {
		return true, fmt.Errorf("%w: incompatible managed log content type", controllerclient.ErrProtocol)
	}
	reader := bufio.NewReaderSize(response.Body, controller.MaxManagedLogRecordBytes+1)
	total := 0
	for {
		line, readErr := reader.ReadSlice('\n')
		total += len(line)
		if len(line) > controller.MaxManagedLogRecordBytes || total > controller.MaxManagedLogBytes || readErr == bufio.ErrBufferFull {
			return true, fmt.Errorf("%w: managed log byte bound exceeded", controllerclient.ErrProtocol)
		}
		if readErr != nil {
			if run.Err() != nil {
				return true, &managedLogsClientError{"managed log read canceled or timed out", errors.Join(run.Err(), readErr)}
			}
			if readErr == io.EOF {
				return true, fmt.Errorf("%w: managed log stream ended without a terminal event", controllerclient.ErrProtocol)
			}
			return true, &managedLogsClientError{"managed log response read failed", readErr}
		}
		var event controller.ManagedLogEvent
		if err := contracts.Decode(bytes.NewReader(line), &event); err != nil {
			return true, fmt.Errorf("%w: malformed managed log event", controllerclient.ErrProtocol)
		}
		if err := event.Validate(); err != nil || event.OwnerID != id {
			return true, fmt.Errorf("%w: incompatible managed log event", controllerclient.ErrProtocol)
		}
		if n, err := out.Write(line); err != nil {
			return true, err
		} else if n != len(line) {
			return true, io.ErrShortWrite
		}
		switch event.Type {
		case "end":
			return true, nil
		case "error":
			return true, fmt.Errorf("managed log retrieval failed: %s (HTTP %d)", event.Reason, event.HTTPStatus)
		}
	}
}
