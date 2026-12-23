import { z } from "zod";
import { blockedHostReason } from "./ssrf.ts";

/** Dot-separated lowercase segments, e.g. payment.succeeded */
export const eventType = z
  .string()
  .max(100)
  .regex(/^[a-z0-9_]+(\.[a-z0-9_]+)*$/, "must look like 'payment.succeeded'");

const subscribedType = z.union([z.literal("*"), eventType]);

/**
 * Endpoint URL rules: https (http only when ALLOW_HTTP_ENDPOINTS=true), no credentials in the URL,
 * and no private/internal hosts (SSRF). Hostnames are checked again at connect time, see ssrf.ts.
 */
export const endpointUrl = z
  .string()
  .max(2048)
  .superRefine((value, ctx) => {
    let url: URL;
    try {
      url = new URL(value);
    } catch {
      ctx.addIssue({ code: "custom", message: "must be a valid URL" });
      return;
    }
    const httpAllowed = process.env.ALLOW_HTTP_ENDPOINTS === "true";
    if (url.protocol !== "https:" && !(url.protocol === "http:" && httpAllowed)) {
      ctx.addIssue({ code: "custom", message: httpAllowed ? "must be an http(s):// URL" : "must be an https:// URL" });
      return;
    }
    if (url.username || url.password) {
      ctx.addIssue({ code: "custom", message: "must not contain credentials" });
      return;
    }
    const reason = blockedHostReason(url);
    if (reason) ctx.addIssue({ code: "custom", message: `not allowed: ${reason}` });
  });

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

export const listDeliveriesQuery = z.object({
  status: z.enum(["pending", "success", "failed", "dead"]).optional(),
  endpoint_id: z.uuid().optional(),
  before: z.iso.datetime({ offset: true }).optional(),
  limit: z.coerce.number().int().min(1).max(100).default(50),
});

export type ListDeliveriesQuery = z.infer<typeof listDeliveriesQuery>;
export type CreateEndpointInput = z.infer<typeof createEndpointBody>;
export type UpdateEndpointInput = z.infer<typeof updateEndpointBody>;
export type PublishEventInput = z.infer<typeof publishEventBody>;
