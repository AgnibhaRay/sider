package main

import (
	"bufio"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestReadReply(t *testing.T) {
	long := strings.Repeat("x", 200_000)
	for in, want := range map[string]reply{
		"+OK\r\n":                     {kind: '+', data: []byte("OK")},
		"-ERR no\r\n":                 {kind: '-', data: []byte("ERR no")},
		":-12\r\n":                    {kind: ':', data: []byte("-12")},
		"$-1\r\n":                     {kind: '$', null: true},
		"*-1\r\n":                     {kind: '*', null: true},
		"*0\r\n":                      {kind: '*'},
		"$4\r\na\r\nb\r\n":            {kind: '$', data: []byte("a\r\nb")},
		"$200000\r\n" + long + "\r\n": {kind: '$', data: []byte(long)},
		"*2\r\n$1\r\na\r\n*1\r\n:1\r\n": {kind: '*', elems: []reply{
			{kind: '$', data: []byte("a")}, {kind: '*', elems: []reply{{kind: ':', data: []byte("1")}}}}},
	} {
		r := bufio.NewReader(strings.NewReader(in + "+NEXT\r\n"))
		got, err := readReply(r, nil, 0)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%.40q: got %.200v, %v", in, got, err)
		}
		if next, err := readReply(r, nil, 0); err != nil || string(next.data) != "NEXT" {
			t.Errorf("%.40q: not consumed exactly: next is %.40q, %v", in, next.data, err)
		}
	}
	empty, err := readReply(bufio.NewReader(strings.NewReader("$0\r\n\r\n")), nil, 0)
	if err != nil || empty.null || len(empty.data) != 0 {
		t.Errorf("empty bulk string: %+v, %v", empty, err)
	}
}

func TestReadReplyErrors(t *testing.T) {
	for in, want := range map[string]error{
		"":                                      io.EOF,
		"+OK":                                   io.EOF,
		"OK\r\n":                                errProtocol,
		"+OK\n":                                 errProtocol,
		"\r\n":                                  errProtocol,
		"$x\r\n":                                errProtocol,
		"$-2\r\n":                               errProtocol,
		"$99999999999999\r\n":                   errProtocol,
		"$2\r\nabcd":                            errProtocol,
		"$500000000\r\nshort":                   io.ErrUnexpectedEOF,
		"*2\r\n+a\r\n":                          io.ErrUnexpectedEOF,
		"*536870912\r\n+a\r\n":                  io.ErrUnexpectedEOF,
		strings.Repeat("*1\r\n", 20) + "+a\r\n": errProtocol,
	} {
		if _, err := readReply(bufio.NewReader(strings.NewReader(in)), nil, 0); !errors.Is(err, want) {
			t.Errorf("%.40q: got %v, want %v", in, err, want)
		}
	}
}

func FuzzReadReply(f *testing.F) {
	f.Add("*2\r\n$1\r\na\r\n:1\r\n")
	f.Add("$-1\r\n")
	f.Fuzz(func(t *testing.T, in string) {
		// A bulk string that parses must be in the input, terminated.
		rep, err := readReply(bufio.NewReader(strings.NewReader(in)), nil, 0)
		if err == nil && rep.kind == '$' && !rep.null && !strings.Contains(in, "\r\n"+string(rep.data)+"\r\n") {
			t.Errorf("%q parsed as %q", in, rep.data)
		}
	})
}
