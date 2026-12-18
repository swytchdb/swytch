package shared

import (
	"bytes"
	"testing"
)

func TestDiscardPartialErrorReply(t *testing.T) {
	for _, write := range []func(*Writer){
		func(w *Writer) { w.WriteError("ERR failure") },
		func(w *Writer) { w.WriteErrorf("failure") },
		func(w *Writer) { w.WriteBlobError("ERR", "failure") },
		func(w *Writer) { w.WriteWrongType() },
		func(w *Writer) { w.WriteNoAuth() },
		func(w *Writer) { w.WriteWrongNumArguments("test") },
		func(w *Writer) { w.WriteWrongNumArgs("test") },
		func(w *Writer) { w.WriteUnknownCommand("test", nil) },
		func(w *Writer) { w.WriteSyntaxError() },
		func(w *Writer) { w.WriteNotInteger() },
		func(w *Writer) { w.WriteOutOfRange() },
	} {
		for _, protocol := range []ProtocolVersion{RESP2, RESP3} {
			var buf, expected bytes.Buffer

			w, errorWriter := NewWriter(&buf), NewWriter(&expected)
			w.SetProtocol(protocol)
			errorWriter.SetProtocol(protocol)
			write(errorWriter)
			w.WriteArray(2)
			w.WriteOK()

			prefix := buf.String()
			start, count := buf.Len(), w.ErrorCount()
			w.WriteArray(3)
			w.WriteBulkStringStr("partial")
			write(w)
			w.WriteInteger(1)

			if !w.DiscardPartialReply(start, count) || buf.String() != prefix+expected.String() {
				t.Fatalf("protocol %v: got %q, want %q", protocol, buf.String(), prefix+expected.String())
			}

			w.ResetErrorFlag()
			start, count = buf.Len(), w.ErrorCount()
			w.WriteBulkStringStr("-ERR this is a value, not an error")

			if w.DiscardPartialReply(start, count) {
				t.Fatal("stale error affected next command")
			}
		}
	}
}

func TestSimpleErrorFraming(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(*Writer)
		want  string
	}{
		{"joined error", func(w *Writer) { w.WriteError("required effect is not resident\neffect not found on peer") }, "-required effect is not resident effect not found on peer"},
		{"formatted", func(w *Writer) { w.WriteErrorf("one\rtwo") }, "-ERR one two"},
		{"wrong argument count", func(w *Writer) { w.WriteWrongNumArguments("a\nb") }, "-ERR wrong number of arguments for 'a b' command"},
		{"wrong args", func(w *Writer) { w.WriteWrongNumArgs("a\rb") }, "-ERR wrong number of args for 'a b' command"},
		{"unknown command", func(w *Writer) { w.WriteUnknownCommand("a\nb", [][]byte{[]byte("x\r\ny")}) }, "-ERR unknown command 'a b', with args beginning with: 'x  y'"},
		{"blob error", func(w *Writer) { w.WriteBlobError("ERR", "a\nb") }, "-ERR a b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, protocol := range []ProtocolVersion{RESP2, RESP3} {
				var buf bytes.Buffer
				w := NewWriter(&buf)
				w.SetProtocol(protocol)
				w.WriteBulkStringStr("a\nb")
				tc.write(w)
				w.WriteOK()
				frame := tc.want
				if tc.name == "blob error" && protocol == RESP3 {
					frame = "!7\r\nERR a\nb"
				}
				want := "$3\r\na\nb\r\n" + frame + "\r\n+OK\r\n"
				if buf.String() != want {
					t.Fatalf("protocol %v: got %q, want %q", protocol, buf.String(), want)
				}
			}
		})
	}
}
