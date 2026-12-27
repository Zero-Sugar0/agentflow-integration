# Example: Next.js on Vercel

1. Set `QSTASH_TOKEN`, `UPSTASH_REDIS_REST_URL`, `UPSTASH_REDIS_REST_TOKEN`, `APP_URL`, `AGENTFLOW_API_KEY`, and `AI_GATEWAY_API_KEY` (or deploy on Vercel for OIDC).
2. Start a run:

```bash
curl -X POST $APP_URL/api/flows/runs -H "authorization: Bearer $AGENTFLOW_API_KEY" \
  -H "content-type: application/json" \
  -d '{"workflow":"refund-agent","input":{"orderId":"o_1","message":"Refund my 240 order"}}'
```

3. Stream it (resumes with Last-Event-ID):

```bash
curl -N $APP_URL/api/flows/runs/$RUN_ID/events -H "authorization: Bearer $AGENTFLOW_API_KEY"
```

4. See the steps:

```bash
curl $APP_URL/api/flows/runs/$RUN_ID/steps -H "authorization: Bearer $AGENTFLOW_API_KEY"
```

5. Approve the gate named in the `hook.created` event:

```bash
curl -X POST $APP_URL/api/flows/runs/$RUN_ID/approvals/$NAME \
  -H "authorization: Bearer $AGENTFLOW_API_KEY" -H "content-type: application/json" \
  -d '{"approved":true,"by":"ops@example.com"}'
```
