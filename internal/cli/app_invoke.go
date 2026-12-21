package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/urfave/cli/v3"

	"relay/internal/worker"
)

// invokeStdinArg is the positional marker that explicitly selects stdin as the
// event source. It is the ONLY way `app invoke` reads stdin: a bare NAME never
// reads it implicitly, so the command cannot block on an open stream.
const invokeStdinArg = "-"

// appInvokeCommand builds `relay app invoke NAME [JSON|-]`: it resolves an
// operator-supplied event (a positional JSON object or `-` for stdin), then asks
// the running worker over its query socket to execute every event rule of NAME
// that matches the event. It never opens the state database, never touches Redis
// or Docker, and never instantiates a runtime in the CLI process: the live
// runner and its warm runtime pool live only in the worker, and the socket is
// the single seam between them. There is deliberately no offline fallback — a
// manual invocation must run against the live worker.
//
// On success the command writes the matching handlers' captured results to
// stdout as JSON: a single matching handler's result verbatim, or an ordered
// array of {"handler","result"} objects when several rules matched. No-match and
// other diagnostics go to stderr so stdout never carries non-JSON. A handler
// failure, or a worker response whose result count does not match its handler
// count, returns a nonzero exit and writes no result JSON: a missing or partial
// captured-result set is never presented as success.
//
// The command is deliberately thin: argument parsing and payload validation
// happen here (so a bad payload is reported without dialing), and the semantic
// work (matching and execution) belongs entirely to the worker's runner.
func appInvokeCommand(deps Dependencies) *cli.Command {
	return &cli.Command{
		Name:      "invoke",
		Usage:     "Invoke an app's matching handlers",
		UsageText: "relay app invoke NAME JSON|-",
		Description: "Run all handlers of NAME whose patterns match the event, synchronously " +
			"on the running worker. Pass the event as a JSON object, or use - to read it from " +
			"stdin; stdin is never read implicitly. Requires a running worker. Manual " +
			"invocations bypass retries and the dead-letter queue. On success the handler " +
			"result JSON is written to stdout (a JSON array when multiple handlers match).",
		Arguments: []cli.Argument{
			&cli.StringArgs{Name: "name", Min: 1, Max: 1, UsageText: "NAME"},
			&cli.StringArgs{Name: "event", Min: 0, Max: 1, UsageText: "JSON|-"},
		},
		StopOnNthArg: stopOnFirstPositional(),
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if cmd.Args().Present() {
				return cli.Exit("app invoke: too many arguments", 2)
			}
			name := cmd.StringArgs("name")[0]

			rawEvent, err := resolveInvokeEvent(cmd.StringArgs("event"), cmd.Reader)
			if err != nil {
				return err
			}

			// Stream results so memory stays bounded by one result frame, never
			// by the aggregate set. A failed invocation writes no completed JSON:
			// a single result is buffered until the stream's end frame, while a
			// multi-result array is left unterminated on any transport failure.
			output := &invokeOutput{writer: cmd.Writer, errWriter: cmd.ErrWriter}
			if _, err := worker.InvokeAppStream(
				ctx, deps.SocketPath, name, rawEvent, output.begin, output.result,
			); err != nil {
				return fmt.Errorf("app invoke: %w", err)
			}
			return output.finish()
		},
	}
}

// invokeOutput writes manual-invocation results without buffering the aggregate
// set. A single result is retained until the stream completes, so a transport
// failure leaves stdout empty. Multiple results stream into an array whose
// closing bracket is written only after the stream's end frame, so a truncated
// stream can only leave invalid, unterminated JSON — never a completed output
// that could be mistaken for success.
type invokeOutput struct {
	writer    io.Writer
	errWriter io.Writer
	invoked   int
	written   int
	single    []worker.InvokeHandlerResult
}

// begin records the handler count before results arrive and opens the array for
// a multi-result invocation. It writes nothing for zero or one handler.
func (o *invokeOutput) begin(invoked int) error {
	o.invoked = invoked
	if invoked <= 1 {
		return nil
	}
	if _, err := io.WriteString(o.writer, "["); err != nil {
		return fmt.Errorf("app invoke: write results: %w", err)
	}
	return nil
}

// result consumes one captured result in declaration order. A single-result
// invocation buffers its one bounded result until finish; a multi-result
// invocation writes each entry immediately.
func (o *invokeOutput) result(handlerResult worker.InvokeHandlerResult) error {
	if len(handlerResult.Result) == 0 || !json.Valid(handlerResult.Result) {
		return fmt.Errorf(
			"app invoke: handler %q returned invalid result JSON", handlerResult.Handler)
	}
	switch {
	case o.invoked == 1:
		o.single = append(o.single[:0], handlerResult)
		return nil
	case o.invoked > 1:
		if o.written > 0 {
			if _, err := io.WriteString(o.writer, ","); err != nil {
				return fmt.Errorf("app invoke: write results: %w", err)
			}
		}
		if err := writeInvokeResultEntry(o.writer, handlerResult); err != nil {
			return err
		}
		o.written++
		return nil
	default:
		return fmt.Errorf(
			"app invoke: worker streamed a result for a zero-handler invocation")
	}
}

// finish completes a successful stream. It writes the buffered single result or
// the array's closing bracket only after InvokeAppStream has observed the end
// frame.
func (o *invokeOutput) finish() error {
	switch {
	case o.invoked == 0:
		fmt.Fprintln(o.errWriter, "No matching handlers")
		return nil
	case o.invoked == 1:
		if len(o.single) != 1 {
			return fmt.Errorf(
				"app invoke: worker reported 1 handler but %d result(s); "+
					"the handlers may have executed",
				len(o.single))
		}
		if _, err := o.writer.Write(o.single[0].Result); err != nil {
			return fmt.Errorf("app invoke: write result: %w", err)
		}
		if _, err := fmt.Fprintln(o.writer); err != nil {
			return fmt.Errorf("app invoke: write result: %w", err)
		}
		return nil
	default:
		if o.written != o.invoked {
			return fmt.Errorf(
				"app invoke: worker reported %d handler(s) but %d result(s); "+
					"the handlers may have executed",
				o.invoked, o.written)
		}
		if _, err := io.WriteString(o.writer, "]\n"); err != nil {
			return fmt.Errorf("app invoke: write results: %w", err)
		}
		return nil
	}
}

// writeInvokeResultEntry writes one {"handler","result"} array entry without
// HTML-escaping the raw result JSON. It buffers only the single entry, so
// memory stays proportional to one result frame.
func writeInvokeResultEntry(w io.Writer, handlerResult worker.InvokeHandlerResult) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(struct {
		Handler string          `json:"handler"`
		Result  json.RawMessage `json:"result"`
	}{Handler: handlerResult.Handler, Result: handlerResult.Result}); err != nil {
		return fmt.Errorf("app invoke: write result: %w", err)
	}
	data := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if _, err := w.Write(data); err != nil {
		return fmt.Errorf("app invoke: write result: %w", err)
	}
	return nil
}

// noInvokeEventError is the shared usage error for a missing payload. It names
// both accepted forms so a bare invocation is self-explanatory.
func noInvokeEventError() error {
	return cli.Exit(
		"app invoke: no event provided (pass a JSON object as an argument or use - to read it from stdin)",
		2,
	)
}

// resolveInvokeEvent resolves the invocation event bytes from the optional
// positional argument. eventArgs is empty when the argument was omitted, in which
// case the command is a usage error and stdin is NOT read: implicit stdin would
// let a bare invocation block on an open stream. The literal "-" explicitly
// selects stdin and reads it to EOF; every other value is treated as inline JSON.
//
// The payload MUST be a JSON object: the matcher is defined over map[string]any,
// so arrays, scalars, and null are rejected here with a clear message rather than
// being sent to the worker to fail opaquely. The returned bytes are the validated
// raw JSON, forwarded verbatim over the socket.
func resolveInvokeEvent(eventArgs []string, stdin io.Reader) (json.RawMessage, error) {
	if len(eventArgs) == 0 {
		return nil, noInvokeEventError()
	}

	raw := []byte(eventArgs[0])
	if eventArgs[0] == invokeStdinArg {
		if stdin == nil {
			return nil, noInvokeEventError()
		}
		data, err := io.ReadAll(stdin)
		if err != nil {
			return nil, fmt.Errorf("app invoke: read stdin: %w", err)
		}
		raw = data
	}

	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, noInvokeEventError()
	}

	return parseInvokeEvent(raw)
}

// parseInvokeEvent validates raw as a JSON object and returns the verbatim
// bytes. Malformed JSON and non-object values are reported separately so the
// operator can tell a syntax error from a shape error.
func parseInvokeEvent(raw []byte) (json.RawMessage, error) {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, fmt.Errorf("app invoke: invalid event JSON: %w", err)
	}
	switch value.(type) {
	case map[string]any:
		return json.RawMessage(raw), nil
	case nil:
		return nil, fmt.Errorf("app invoke: event must be a JSON object, not null")
	default:
		return nil, fmt.Errorf("app invoke: event must be a JSON object")
	}
}

// stopOnFirstPositional makes urfave stop flag parsing after the first
// positional argument, preserving a trailing "-" and anything after it as
// positionals. Without it, urfave swallows the remaining arguments after a lone
// "-", so `NAME - extra` would silently drop `extra` instead of rejecting it.
func stopOnFirstPositional() *int {
	n := 1
	return &n
}
