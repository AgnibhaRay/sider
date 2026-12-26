package server

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// WebSocket opcodes (RFC 6455).
const (
	wsText  = 0x1
	wsClose = 0x8
	wsPing  = 0x9
	wsPong  = 0xA
)

// maxWSPayload bounds client frames, whose content is ignored.
const maxWSPayload = 64 << 10

var errWebSocket = errors.New("websocket closed")

// handleWebSocket streams command events over a WebSocket.
func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Sec-WebSocket-Key")
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || key == "" ||
		r.Header.Get("Sec-WebSocket-Version") != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		writeError(w, http.StatusBadRequest, "expected a WebSocket upgrade")
		return
	}
	// Shutdown does not wait for hijacked connections.
	if !s.track() {
		writeError(w, http.StatusServiceUnavailable, errShuttingDown.Error())
		return
	}
	defer s.background.Done()
	nc, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "upgrade not supported")
		return
	}
	defer nc.Close()
	nc.SetDeadline(time.Time{})

	feed, stop := s.hub.watch()
	defer stop()
	out := bufio.NewWriter(&deadlineWriter{nc, streamWriteWait})
	accept := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	out.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
		base64.StdEncoding.EncodeToString(accept[:]) + "\r\n\r\n")
	if out.Flush() != nil {
		return
	}

	pings := make(chan []byte, 1)
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		defer s.recovered("websocket reader", "")
		for {
			// A live peer answers our pings, so silence means it is gone.
			nc.SetReadDeadline(time.Now().Add(2*s.wsPing + 5*time.Second))
			op, payload, err := readWSFrame(rw.Reader)
			if err != nil || op == wsClose {
				return
			}
			if op == wsPing {
				select {
				case pings <- payload:
				default: // one unanswered ping is enough
				}
			}
		}
	}()

	heartbeat := time.NewTicker(s.wsPing)
	defer heartbeat.Stop()
	for {
		var err error
		select {
		case <-gone:
			writeWSFrame(out, wsClose, []byte{0x03, 0xE8}) // 1000, normal closure
			return
		case <-s.ctx.Done():
			writeWSFrame(out, wsClose, []byte{0x03, 0xE9}) // 1001, going away
			return
		case <-heartbeat.C:
			err = writeWSFrame(out, wsPing, nil)
		case payload := <-pings:
			err = writeWSFrame(out, wsPong, payload)
		case event := <-feed:
			data, _ := json.Marshal(event)
			err = writeWSFrame(out, wsText, data)
		}
		if err != nil {
			return
		}
	}
}

func writeWSFrame(w *bufio.Writer, op byte, payload []byte) error {
	header := []byte{0x80 | op}
	switch n := len(payload); {
	case n < 126:
		header = append(header, byte(n))
	case n <= 0xFFFF:
		header = binary.BigEndian.AppendUint16(append(header, 126), uint16(n))
	default:
		header = binary.BigEndian.AppendUint64(append(header, 127), uint64(n))
	}
	w.Write(header)
	w.Write(payload)
	return w.Flush()
}

func readWSFrame(r *bufio.Reader) (op byte, payload []byte, err error) {
	var head [2]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, nil, err
	}
	op = head[0] & 0x0F
	size := uint64(head[1] & 0x7F)
	if head[1]&0x80 == 0 || op >= wsClose && size > 125 {
		return 0, nil, errWebSocket // clients must mask; control frames are short
	}
	switch size {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		size = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		size = binary.BigEndian.Uint64(ext[:])
	}
	if size > maxWSPayload {
		return 0, nil, errWebSocket
	}
	var mask [4]byte
	if _, err := io.ReadFull(r, mask[:]); err != nil {
		return 0, nil, err
	}
	payload = make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	for i := range payload {
		payload[i] ^= mask[i%4]
	}
	return op, payload, nil
}
