package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"strings"
	"time"
)

type smtpServer struct {
	state     *fakeState
	tlsConfig *tls.Config
	implicit  bool
}

func (s *smtpServer) serve(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go s.handleConn(conn)
	}
}

func (s *smtpServer) handleConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	if s.implicit {
		tlsConn := tls.Server(conn, s.tlsConfig)
		if err := tlsConn.Handshake(); err != nil {
			return
		}
		conn = tlsConn
	}

	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)
	writeLine := func(line string) error {
		if _, err := bw.WriteString(line + "\r\n"); err != nil {
			return err
		}
		return bw.Flush()
	}

	tlsActive := s.implicit
	security := "none"
	if s.implicit {
		security = "tls"
	}
	var authUser, authPass string
	var mailFrom string
	var rcptTo []string

	if err := writeLine("220 smtp.lab ESMTP HeraldMesh Fake"); err != nil {
		return
	}

	for {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Minute))
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		cmd, arg := splitSMTPCmd(line)

		switch cmd {
		case "EHLO":
			_ = writeLine("250-smtp.lab")
			if !s.implicit && !tlsActive {
				_ = writeLine("250-STARTTLS")
			}
			_ = writeLine("250-AUTH PLAIN LOGIN")
			_ = writeLine("250-8BITMIME")
			_ = writeLine("250 OK")

		case "HELO":
			_ = writeLine("250 smtp.lab")

		case "STARTTLS":
			if s.implicit || tlsActive {
				_ = writeLine("503 5.5.1 TLS already active")
				continue
			}
			if err := writeLine("220 2.0.0 Ready to start TLS"); err != nil {
				return
			}
			tlsConn := tls.Server(conn, s.tlsConfig)
			if err := tlsConn.Handshake(); err != nil {
				return
			}
			conn = tlsConn
			br = bufio.NewReader(conn)
			bw = bufio.NewWriter(conn)
			tlsActive = true
			security = "starttls"
			// RFC 3207 §4.2: descartar estado previo tras STARTTLS.
			authUser, authPass = "", ""
			mailFrom, rcptTo = "", nil

		case "AUTH":
			parts := strings.Fields(arg)
			if len(parts) == 0 {
				_ = writeLine("501 5.5.4 Missing auth mechanism")
				continue
			}
			mech := strings.ToUpper(parts[0])
			switch mech {
			case "PLAIN":
				var b64 string
				if len(parts) >= 2 {
					b64 = parts[1]
				} else {
					if err := writeLine("334 "); err != nil {
						return
					}
					resp, err := br.ReadString('\n')
					if err != nil {
						return
					}
					b64 = strings.TrimSpace(resp)
				}
				decoded, err := base64.StdEncoding.DecodeString(b64)
				if err != nil {
					_ = writeLine("501 5.5.2 Invalid base64")
					continue
				}
				fields := bytes.SplitN(decoded, []byte{0}, 3)
				if len(fields) < 3 {
					_ = writeLine("535 5.7.8 Authentication credentials invalid")
					continue
				}
				candUser := string(fields[1])
				candPass := string(fields[2])
				ok, closed := s.applyAuthRule(conn, writeLine, candUser, candPass)
				if closed {
					return
				}
				if ok {
					authUser, authPass = candUser, candPass
				}
			case "LOGIN":
				if err := writeLine("334 VXNlcm5hbWU6"); err != nil {
					return
				}
				uLine, err := br.ReadString('\n')
				if err != nil {
					return
				}
				uBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(uLine))
				if err != nil {
					_ = writeLine("501 5.5.2 Invalid base64")
					continue
				}
				if err := writeLine("334 UGFzc3dvcmQ6"); err != nil {
					return
				}
				pLine, err := br.ReadString('\n')
				if err != nil {
					return
				}
				pBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(pLine))
				if err != nil {
					_ = writeLine("501 5.5.2 Invalid base64")
					continue
				}
				candUser := string(uBytes)
				candPass := string(pBytes)
				ok, closed := s.applyAuthRule(conn, writeLine, candUser, candPass)
				if closed {
					return
				}
				if ok {
					authUser, authPass = candUser, candPass
				}
			default:
				_ = writeLine("504 5.5.4 Unrecognized authentication type")
			}

		case "MAIL":
			mailFrom = extractAngleAddr(arg)
			rcptTo = nil
			_ = writeLine("250 2.1.0 OK")

		case "RCPT":
			addr := extractAngleAddr(arg)
			rcptTo = append(rcptTo, addr)
			_ = writeLine("250 2.1.5 OK")

		case "DATA":
			if len(rcptTo) == 0 {
				_ = writeLine("503 5.5.1 Need RCPT command")
				continue
			}
			if err := writeLine("354 Start mail input; end with <CRLF>.<CRLF>"); err != nil {
				return
			}
			var rawBuf bytes.Buffer
			for {
				dline, err := br.ReadString('\n')
				if err != nil {
					return
				}
				trimmed := strings.TrimRight(dline, "\r\n")
				if trimmed == "." {
					break
				}
				if strings.HasPrefix(trimmed, "..") {
					trimmed = trimmed[1:]
				}
				rawBuf.WriteString(trimmed)
				rawBuf.WriteString("\r\n")
			}

			rule := s.state.resolveRule("smtp", smtpCreds(authUser, authPass)...)
			switch rule.Mode {
			case ModeUnauthorized:
				code := rule.SMTPCode
				if code == 0 {
					code = 535
				}
				_ = writeLine(fmt.Sprintf("%d 5.7.8 Authentication credentials invalid", code))
				mailFrom, rcptTo = "", nil
				continue
			case ModeNotFound:
				code := rule.SMTPCode
				if code == 0 {
					code = 550
				}
				_ = writeLine(fmt.Sprintf("%d 5.1.1 Recipient address rejected", code))
				mailFrom, rcptTo = "", nil
				continue
			case ModeRateLimited:
				code := rule.SMTPCode
				if code == 0 {
					code = 450
				}
				_ = writeLine(fmt.Sprintf("%d 4.2.1 Too many requests, try again later", code))
				mailFrom, rcptTo = "", nil
				continue
			case ModeServerError:
				code := rule.SMTPCode
				if code == 0 {
					code = 451
				}
				_ = writeLine(fmt.Sprintf("%d 4.3.0 Temporary local problem", code))
				mailFrom, rcptTo = "", nil
				continue
			case ModeHang:
				s.waitHang()
				return
			case ModeRefuse:
				return
			}

			subject, body := parseSMTPMessage(rawBuf.Bytes())
			cred := authPass
			if cred == "" {
				cred = authUser
			}
			target := strings.Join(rcptTo, ",")
			s.state.record(RecordedMessage{
				Channel:    "smtp",
				Credential: cred,
				Target:     target,
				Targets:    append([]string(nil), rcptTo...),
				From:       mailFrom,
				Subject:    subject,
				Text:       body,
				Security:   security,
			})
			_ = writeLine("250 2.0.0 OK queued")
			mailFrom, rcptTo = "", nil

		case "RSET":
			mailFrom, rcptTo = "", nil
			_ = writeLine("250 2.0.0 OK")

		case "NOOP":
			_ = writeLine("250 2.0.0 OK")

		case "QUIT":
			_ = writeLine("221 2.0.0 Bye")
			return

		default:
			_ = writeLine("500 5.5.1 Command unrecognized")
		}
	}
}

func (s *smtpServer) waitHang() {
	timer := time.NewTimer(s.state.hangWait)
	defer timer.Stop()
	select {
	case <-s.state.stopCh:
	case <-timer.C:
	}
}

func (s *smtpServer) applyAuthRule(conn net.Conn, writeLine func(string) error, user, pass string) (accepted bool, closed bool) {
	creds := smtpCreds(user, pass)
	rule := s.state.peekRule("smtp", creds...)
	switch rule.Mode {
	case ModeUnauthorized:
		rule = s.state.resolveRule("smtp", creds...)
		code := rule.SMTPCode
		if code == 0 {
			code = 535
		}
		_ = writeLine(fmt.Sprintf("%d 5.7.8 Authentication credentials invalid", code))
		return false, false
	case ModeRefuse:
		_ = s.state.resolveRule("smtp", creds...)
		_ = conn.Close()
		return false, true
	case ModeHang:
		_ = s.state.resolveRule("smtp", creds...)
		s.waitHang()
		return false, true
	case ModeRateLimited, ModeServerError, ModeNotFound:
		// Se permite pasar AUTH sin consumir count para que el error se aplique en DATA.
		_ = writeLine("235 2.7.0 Authentication successful")
		return true, false
	default:
		_ = writeLine("235 2.7.0 Authentication successful")
		return true, false
	}
}

func smtpCreds(user, pass string) []string {
	var out []string
	if user != "" && pass != "" {
		out = append(out, user+":"+pass)
	}
	if pass != "" {
		out = append(out, pass)
	}
	if user != "" {
		out = append(out, user)
	}
	return out
}

func splitSMTPCmd(line string) (string, string) {
	if i := strings.IndexByte(line, ' '); i >= 0 {
		return strings.ToUpper(line[:i]), strings.TrimSpace(line[i+1:])
	}
	return strings.ToUpper(strings.TrimSpace(line)), ""
}

func extractAngleAddr(arg string) string {
	start := strings.IndexByte(arg, '<')
	end := strings.IndexByte(arg, '>')
	if start >= 0 && end > start {
		return strings.TrimSpace(arg[start+1 : end])
	}
	if i := strings.IndexByte(arg, ':'); i >= 0 {
		return strings.TrimSpace(arg[i+1:])
	}
	return strings.TrimSpace(arg)
}

func parseSMTPMessage(raw []byte) (subject string, body string) {
	msg, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return "", string(raw)
	}
	dec := new(mime.WordDecoder)
	rawSubj := msg.Header.Get("Subject")
	if decoded, err := dec.DecodeHeader(rawSubj); err == nil {
		subject = decoded
	} else {
		subject = rawSubj
	}
	cte := strings.ToLower(strings.TrimSpace(msg.Header.Get("Content-Transfer-Encoding")))
	var r io.Reader = msg.Body
	switch cte {
	case "quoted-printable":
		r = quotedprintable.NewReader(msg.Body)
	case "base64":
		r = base64.NewDecoder(base64.StdEncoding, msg.Body)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return subject, string(raw)
	}
	return subject, strings.TrimRight(string(b), "\r\n")
}
