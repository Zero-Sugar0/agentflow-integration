import { flows } from "../flows";

type Ticket = { orderId: string; message: string };

// Stand-ins for your data layer. Put every side effect in a step or a tool.
async function fetchOrder(orderId: string) {
  return { orderId, total: 240, status: "delivered" as const };
}
async function issueRefund(orderId: string, amount: number) {
  return { refunded: amount, orderId };
}
async function notifyCustomer(orderId: string, text: string) {
  return { sent: true, orderId, text };
}

flows.define<Ticket, { reply: string; refund?: number }>("refund-agent", async (ctx) => {
  const { orderId, message } = ctx.input;
  const order = await ctx.step("load-order", () => fetchOrder(orderId));

  const agent = await ctx.agent("support", {
    system: `You resolve refund requests. Order ${order.orderId} total is ${order.total}. Refunds above 100 need approval.`,
    prompt: message,
    maxTurns: 6,
    tools: {
      issue_refund: {
        description: "Refund an amount to the original payment method.",
        inputSchema: {
          type: "object",
          properties: { orderId: { type: "string" }, amount: { type: "number" } },
          required: ["orderId", "amount"],
        },
        requiresApproval: (args: { amount: number }) => args.amount > 100,
        execute: ({ orderId, amount }: { orderId: string; amount: number }) => issueRefund(orderId, amount),
      },
    },
  });

  // A human can also be asked to confirm, with a deadline. A timeout is data, not an error.
  const followUp = await ctx.hook<{ ack: boolean }>("customer-ack", { timeout: "2d" });
  if (followUp.timedOut) {
    await ctx.step("notify-timeout", () => notifyCustomer(orderId, "We have not heard back. Your case stays open."));
  }

  return { reply: agent.text };
});
