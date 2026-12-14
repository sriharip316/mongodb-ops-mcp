package tools

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// sent is a tool input whose documents mean what their key order says.
const sent = `{"sort":{"zz":-1,"aa":1},"hint":{"b":1,"a":-1}}`

// echoServer is a server with one tool that checks its arguments as they
// arrive, under the transport's name.
func echoServer(t *testing.T, label string) *mcp.Server {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "dev"}, nil)
	// AddTool panics on a tool whose schema cannot be derived; this one has
	// none to go wrong.
	mcp.AddTool(server, &mcp.Tool{Name: "echo", Description: "x"},
		func(_ context.Context, req *mcp.CallToolRequest, _ map[string]any) (*mcp.CallToolResult, any, error) {
			if got := string(req.Params.Arguments); got != sent {
				t.Errorf("%s: the handler got %s, want it as sent", label, got)
			}
			return nil, map[string]any{"ok": true}, nil
		})
	return server
}

// TestArgumentsArriveAsSent: the SDK hands a handler the arguments of a
// call exactly as they were sent, over its in-memory transport and over
// Streamable HTTP. explain_query depends on it: a sort specification, an
// index key and a hint are documents whose key order is their meaning, and
// the typed input has already lost that order.
func TestArgumentsArriveAsSent(t *testing.T) {
	ctx := t.Context()
	newClient := func(t *testing.T, transport mcp.Transport) *mcp.ClientSession {
		t.Helper()
		session, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "dev"}, nil).Connect(ctx, transport, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		return session
	}
	call := func(t *testing.T, session *mcp.ClientSession) {
		t.Helper()
		if _, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo", Arguments: json.RawMessage(sent)}); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("in memory", func(t *testing.T) {
		ct, st := mcp.NewInMemoryTransports()
		served, err := echoServer(t, "in memory").Connect(ctx, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = served.Close() })
		call(t, newClient(t, ct))
	})

	t.Run("streamable HTTP", func(t *testing.T) {
		srv := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
			return echoServer(t, "Streamable HTTP")
		}, nil))
		t.Cleanup(srv.Close)
		call(t, newClient(t, &mcp.StreamableClientTransport{Endpoint: srv.URL}))
	})
}
