export class StatusError extends Error {
  constructor(public statusCode: number, message: string, opts?: ErrorOptions) {
    super(message, opts)
  }
}

export class CustomError extends StatusError {
  constructor(public statusCode: number, public body: any, opts?: ErrorOptions) {
    super(statusCode, 'CustomError', opts)
  }
}

export function Invalid(message: string, opts?: ErrorOptions) {
  throw new StatusError(400, message, opts)
}

export function Unauthorized(message: string, opts?: ErrorOptions) {
  throw new StatusError(401, message, opts)
}

export function Forbidden(message: string, opts?: ErrorOptions) {
  throw new StatusError(403, message, opts)
}

export function NotFound(message: string, opts?: ErrorOptions) {
  throw new StatusError(404, message, opts)
}

export function Conflict(message: string, opts?: ErrorOptions) {
  throw new StatusError(409, message, opts)
}

export function Gone(message: string, opts?: ErrorOptions) {
  throw new StatusError(410, message, opts)
}

export function Internal(message: string, opts?: ErrorOptions) {
  throw new StatusError(500, message, opts)
}
