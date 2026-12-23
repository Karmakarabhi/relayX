export type ApiErrorStatus = 400 | 401 | 403 | 404 | 409 | 413 | 422 | 500;

export class ApiError extends Error {
  readonly status: ApiErrorStatus;
  readonly code: string;
  readonly details?: unknown;

  constructor(status: ApiErrorStatus, code: string, message: string, details?: unknown) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export const notFound = (what: string) => new ApiError(404, "not_found", `${what} not found`);
