import { z } from "zod";

/** Dot-separated lowercase segments, e.g. payment.succeeded */
export const eventType = z
  .string()
  .max(100)
  .regex(/^[a-z0-9_]+(\.[a-z0-9_]+)*$/, "must look like 'payment.succeeded'");

const subscribedType = z.union([z.literal("*"), eventType]);

function isAllowedUrl(value: string): boolean {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return false;
  }
  if (url.protocol === "https:") return true;
  return url.protocol === "http:" && process.env.ALLOW_HTTP_ENDPOINTS === "true";
}

// Note: full SSRF protection (DNS resolution + private IP blocking) happens at delivery time (Week 3).
export const endpointUrl = z
  .string()
  .max(2048)
  .refine(isAllowedUrl, "must be a valid https:// URL");

export const createEndpointBody = z.object({
  url: endpointUrl,
  event_types: z.array(subscribedType).min(1).max(50),
  description: z.string().max(500).optional(),
});

export const updateEndpointBody = z
  .object({
    url: endpointUrl.optional(),
    event_types: z.array(subscribedType).min(1).max(50).optional(),
    description: z.string().max(500).nullable().optional(),
    status: z.enum(["active", "disabled"]).optional(),
  })
  .refine((b) => Object.keys(b).length > 0, "at least one field is required");

export const publishEventBody = z.object({
  type: eventType,
  payload: z.record(z.string(), z.unknown()),
});

export const idempotencyKey = z.string().min(1).max(255);

export type CreateEndpointInput = z.infer<typeof createEndpointBody>;
export type UpdateEndpointInput = z.infer<typeof updateEndpointBody>;
export type PublishEventInput = z.infer<typeof publishEventBody>;
