package airflowapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type networkErrorInfo struct {
	Timestamp time.Time `json:"timestamp"`
	Op        string    `json:"op,omitempty"`
	Net       string    `json:"net,omitempty"`
	Addr      string    `json:"addr,omitempty"`
	Syscall   string    `json:"syscall,omitempty"`
	Errno     int       `json:"errno,omitempty"`
	ErrCode   string    `json:"err_code,omitempty"`
	Message   string    `json:"message"`
	IsTimeout bool      `json:"is_timeout"`
}

func (n *networkErrorInfo) String() string {
	return fmt.Sprintf("[NET_ERROR] Op: %s | Net: %s | Addr: %s | Code: %s(%d) | Timeout: %v | Msg: %s",
		n.Op, n.Net, n.Addr, n.ErrCode, n.Errno, n.IsTimeout, n.Message,
	)
}

func (n *networkErrorInfo) toLogMsg(debugInfo string) *LogMsg {
	dbgInfo := n.String()
	if debugInfo != "" {
		dbgInfo += " | Additional Info: " + debugInfo
	}
	return &LogMsg{
		Layer: "TRANSPORT",
		Level: "ERROR",
		Code:  n.Errno,
		Msg:   n.Message,
		Debug: dbgInfo,
	}
}

func parseNetworkError(err error) *networkErrorInfo {
	if err == nil {
		return nil
	}

	info := networkErrorInfo{
		Timestamp: time.Now(),
		Message:   err.Error(),
	}

	if errors.Is(err, context.DeadlineExceeded) {
		info.IsTimeout = true
		info.ErrCode = "DEADLINE_EXCEEDED"
	} else if errors.Is(err, context.Canceled) {
		info.ErrCode = "CANCELED"
	}

	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
		info.IsTimeout = true
	}

	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok {
		info.Op = "dns"
		info.Addr = dnsErr.Name
		info.ErrCode = "DNS_ERROR"
		if dnsErr.IsNotFound {
			info.ErrCode = "DNS_NOT_FOUND"
		}
	}

	_, isTLS := errors.AsType[*tls.CertificateVerificationError](err)
	_, isX509 := errors.AsType[x509.UnknownAuthorityError](err)
	if isTLS || isX509 {
		info.ErrCode = "TLS_CERT_ERROR"
	}

	if opErr, ok := errors.AsType[*net.OpError](err); ok {
		info.Op = opErr.Op
		info.Net = opErr.Net
		if opErr.Addr != nil {
			info.Addr = opErr.Addr.String()
		}
	}

	if sysCallErr, ok := errors.AsType[*os.SyscallError](err); ok {
		info.Syscall = sysCallErr.Syscall
	}

	if errno, ok := errors.AsType[syscall.Errno](err); ok {
		info.Errno = int(errno)
		if name := unix.ErrnoName(unix.Errno(errno)); name != "" {
			info.ErrCode = name
		} else {
			info.ErrCode = fmt.Sprintf("SYS_%d", errno)
		}
	}

	return &info
}

type airflowErrorResponse struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
}

type httpError struct {
	StatusCode int
	Status     string
	Method     string
	URL        string
	Title      string
	Detail     string
	RawBody    string
}

func (e *httpError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("[HTTP_%d] %s %s: %s (%s)", e.StatusCode, e.Method, e.URL, e.Title, e.Detail)
	}
	return fmt.Sprintf("[HTTP_%d] %s %s: %s", e.StatusCode, e.Method, e.URL, e.RawBody)
}

func (e *httpError) toLogMsg(debugInfo string) *LogMsg {
	dbg := fmt.Sprintf("Method: %s | URL: %s | Title: %s | Body: %s", e.Method, e.URL, e.Title, e.RawBody)
	if debugInfo != "" {
		dbg += " | Additional Info: " + debugInfo
	}

	msg := e.Detail
	if msg == "" {
		msg = e.Status
	}

	return &LogMsg{
		Layer: "APPLICATION",
		Level: "ERROR",
		Code:  e.StatusCode,
		Msg:   msg,
		Debug: dbg,
	}
}

func checkHTTPResponse(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	rawBody := string(bodyBytes)
	if err != nil {
		rawBody = fmt.Sprintf("<failed to read body: %v>", err)
	}

	hErr := &httpError{
		StatusCode: resp.StatusCode,
		Status:     resp.Status,
		Method:     resp.Request.Method,
		URL:        resp.Request.URL.String(),
		RawBody:    rawBody,
	}

	var afErr airflowErrorResponse
	if json.Unmarshal(bodyBytes, &afErr) == nil && (afErr.Title != "" || afErr.Detail != "") {
		hErr.Title = afErr.Title
		hErr.Detail = afErr.Detail
	}

	return hErr
}

func errorToLogMsg(err error, debugInfo string) *LogMsg {
	if err == nil {
		return nil
	}
	if httpErr, ok := errors.AsType[*httpError](err); ok {
		return httpErr.toLogMsg(debugInfo)
	}
	return parseNetworkError(err).toLogMsg(debugInfo)
}

func marshalError(err error, contextInfo string) *LogMsg {
	return &LogMsg{
		Layer: "APPLICATION",
		Level: "ERROR",
		Code:  -1,
		Msg:   err.Error(),
		Debug: contextInfo,
	}
}

func unmarshalError(err error, contextInfo string, raw []byte) *LogMsg {
	preview := string(raw)
	if len(preview) > 2048 {
		preview = preview[:2048] + "...<truncated>"
	}
	return &LogMsg{
		Layer: "APPLICATION",
		Level: "ERROR",
		Code:  -1,
		Msg:   err.Error(),
		Debug: fmt.Sprintf("%s | RawBody: %s", contextInfo, preview),
	}
}