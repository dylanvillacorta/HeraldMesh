package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/textproto"
	"strings"

	smtpSvc "github.com/nicholas-fedor/shoutrrr/pkg/services/email/smtp"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func (s *ShoutrrrSender) sendEmail(ctx context.Context, req Request) error {
	var cfgData model.EmailConfig
	if err := json.Unmarshal(req.Destination.Config, &cfgData); err != nil {
		return &SendError{Kind: ErrorPermanent, Message: "configuración de correo inválida"}
	}
	if err := model.ValidateDestinationData(req.Destination, false); err != nil {
		return &SendError{
			Kind:    ErrorPermanent,
			Message: sanitize("configuración de correo inválida: "+err.Error(), secretsForReq(req)),
		}
	}

	secrets := secretsForReq(req, cfgData.Username, req.Destination.Secrets.Password)

	// E5: título como asunto (sin título, "Notificación de <cliente>"), limpiando CR/LF.
	subject := StripHeaderCRLF(req.Title)
	if subject == "" {
		clientName := StripHeaderCRLF(req.ClientName)
		if clientName != "" {
			subject = "Notificación de " + clientName
		} else {
			subject = "Notificación"
		}
	}
	fromName := StripHeaderCRLF(cfgData.FromName)

	var enc = smtpSvc.EncMethods.Auto
	var useStartTLS bool
	var requireStartTLS bool
	switch cfgData.Security {
	case model.EmailSecurityTLS:
		enc = smtpSvc.EncMethods.ImplicitTLS
		useStartTLS = false
		requireStartTLS = false
	case model.EmailSecurityStartTLS:
		enc = smtpSvc.EncMethods.ExplicitTLS
		useStartTLS = true
		requireStartTLS = true
	case model.EmailSecurityNone:
		enc = smtpSvc.EncMethods.None
		useStartTLS = false
		requireStartTLS = false
	default:
		return &SendError{Kind: ErrorPermanent, Message: "seguridad SMTP no soportada"}
	}

	auth := smtpSvc.AuthTypes.None
	if cfgData.Username != "" {
		auth = smtpSvc.AuthTypes.Plain
	}

	attemptCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// E6: enviar destinatario por destinatario para distinguir exactamente
	// entre errores temporales y definitivos dentro del mismo destino, y en el
	// mismo nodo no repetir destinatarios enviados ni con error definitivo.
	var tempErrs []string
	var permErrs []string

	for _, recipient := range cfgData.To {
		if req.Resume != nil && req.Resume.Recipients != nil {
			if st, done := req.Resume.Recipients[recipient]; done {
				if st.Sent {
					continue
				}
				if st.Permanent {
					permErrs = append(permErrs, fmt.Sprintf("%s: %s", recipient, st.Error))
					continue
				}
			}
		}
		if err := attemptCtx.Err(); err != nil {
			tempErrs = append(tempErrs, fmt.Sprintf("%s: %s", recipient, sanitize(err.Error(), secrets)))
			continue
		}

		smtpCfg := &smtpSvc.Config{
			Host:            strings.TrimSpace(cfgData.Host),
			Port:            uint16(cfgData.Port),
			Username:        cfgData.Username,
			Password:        req.Destination.Secrets.Password,
			FromAddress:     cfgData.From,
			FromName:        fromName,
			Subject:         subject,
			ToAddresses:     []string{recipient},
			Auth:            auth,
			Encryption:      enc,
			UseStartTLS:     useStartTLS,
			RequireStartTLS: requireStartTLS,
			UseHTML:         false, // E5: texto plano siempre.
			Timeout:         s.timeout,
		}

		svc := &smtpSvc.Service{}
		if err := svc.Initialize(smtpCfg.GetURL(), noopLogger{}); err != nil {
			cleanMsg := sanitize(err.Error(), secrets)
			if req.Resume != nil {
				if req.Resume.Recipients == nil {
					req.Resume.Recipients = make(map[string]RecipientState)
				}
				req.Resume.Recipients[recipient] = RecipientState{Permanent: true, Error: cleanMsg}
			}
			permErrs = append(permErrs, fmt.Sprintf("%s: %s", recipient, cleanMsg))
			continue
		}
		if s.dialContext != nil {
			svc.SetDialContext(s.dialContext)
		}

		err := svc.SendContext(attemptCtx, req.Message, nil)
		if err == nil {
			if req.Resume != nil {
				if req.Resume.Recipients == nil {
					req.Resume.Recipients = make(map[string]RecipientState)
				}
				req.Resume.Recipients[recipient] = RecipientState{Sent: true}
			}
			continue
		}

		kind := classifySMTPError(err)
		cleanMsg := sanitize(err.Error(), secrets)
		if kind == ErrorTemporary {
			tempErrs = append(tempErrs, fmt.Sprintf("%s: %s", recipient, cleanMsg))
		} else {
			if req.Resume != nil {
				if req.Resume.Recipients == nil {
					req.Resume.Recipients = make(map[string]RecipientState)
				}
				req.Resume.Recipients[recipient] = RecipientState{Permanent: true, Error: cleanMsg}
			}
			permErrs = append(permErrs, fmt.Sprintf("%s: %s", recipient, cleanMsg))
		}
	}

	if len(tempErrs) == 0 && len(permErrs) == 0 {
		return nil
	}
	if len(tempErrs) > 0 {
		detail := "SMTP temporal: " + strings.Join(append(tempErrs, permErrs...), "; ")
		return &SendError{
			Kind:    ErrorTemporary,
			Message: sanitize(detail, secrets),
		}
	}
	detail := "SMTP definitivo: " + strings.Join(permErrs, "; ")
	return &SendError{
		Kind:    ErrorPermanent,
		Message: sanitize(detail, secrets),
	}
}

// classifySMTPError aplica la regla E2 para SMTP:
// 5xx (incluidas credenciales rechazadas) y errores de configuración son definitivos;
// 4xx, red, TLS, DNS y plazos vencidos son temporales.
func classifySMTPError(err error) ErrorKind {
	if errors.Is(err, smtpSvc.ErrFromAddressMissing) ||
		errors.Is(err, smtpSvc.ErrToAddressMissing) ||
		errors.Is(err, smtpSvc.ErrHostMissing) ||
		errors.Is(err, smtpSvc.ErrInvalidAddress) ||
		errors.Is(err, smtpSvc.ErrInvalidOAuth2Settings) {
		return ErrorPermanent
	}

	var tpErr *textproto.Error
	if errors.As(err, &tpErr) {
		if tpErr.Code >= 500 && tpErr.Code <= 599 {
			return ErrorPermanent
		}
		return ErrorTemporary
	}

	// Ante la duda, temporal (E2).
	return ErrorTemporary
}
