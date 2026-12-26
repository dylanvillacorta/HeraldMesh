export const MESSAGE_STATUS = {
  sent: { label: 'Enviado', tone: 'ok' },
  pending: { label: 'Pendiente', tone: 'warn' },
  partial: { label: 'Parcial', tone: 'warn' },
  failed: { label: 'Fallido', tone: 'error' },
};

export const DELIVERY_STATUS = {
  sent: { label: 'Enviado', tone: 'ok' },
  pending: { label: 'Pendiente', tone: 'warn' },
  failed: { label: 'Fallido', tone: 'error' },
};

export const NODE_STATUS = {
  ok: { label: 'En línea', tone: 'ok' },
  unreachable: { label: 'Sin contacto', tone: 'error' },
  unauthorized: { label: 'No autorizado', tone: 'error' },
  unknown: { label: 'Desconocido', tone: 'neutral' },
};

export const CLUSTER_STATE = {
  ok: { label: 'Operativo', tone: 'ok' },
  removed: { label: 'Retirado del clúster', tone: 'error' },
  disabled: { label: 'Deshabilitado', tone: 'warn' },
};

export const DESTINATION_TYPES = {
  telegram: 'Telegram',
  email: 'Correo (SMTP)',
};

export const EMAIL_SECURITY_LABELS = {
  tls: 'TLS directo (465)',
  starttls: 'STARTTLS (587)',
  none: 'Sin cifrado',
};

export const CONFLICT_KIND_LABELS = {
  node: 'Nodo',
  client: 'Cliente',
  token: 'Token',
  destination: 'Destino',
  route: 'Ruta',
  admin: 'Administrador',
};

export const WARNING_TITLE = {
  clock_skew: 'Desvío de reloj',
  node_unauthorized: 'Nodo sin autorización',
  node_unreachable: 'Nodo sin contacto',
  disk_error: 'Error de disco',
  read_only: 'Modo solo lectura',
  rejoin_required: 'Debe volver a unirse',
  removed: 'Nodo retirado',
  no_public_url: 'Falta dirección pública',
};
