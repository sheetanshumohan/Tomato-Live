const env = require('../../config/env');
const { AppError } = require('../../middleware/errorHandler');

async function chatCompletion({
  messages,
  tools,
  apiKey = env.AI_API_KEY,
  model = env.AI_MODEL,
  baseUrl = env.AI_BASE_URL,
  timeoutMs = env.AI_TIMEOUT_MS,
}) {
  if (!apiKey || !apiKey.trim()) {
    throw new AppError(
      'AI support is not configured on this server (missing AI_API_KEY)',
      503,
      'AI_NOT_CONFIGURED'
    );
  }

  const endpoint = `${baseUrl.replace(/\/+$/, '')}/chat/completions`;
  let response;

  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${apiKey}`,
      },
      body: JSON.stringify({
        model,
        messages,
        tools,
        tool_choice: 'auto',
        temperature: 0,
      }),
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    if (err && (err.name === 'TimeoutError' || err.name === 'AbortError')) {
      throw new AppError('AI provider request timed out', 504, 'AI_TIMEOUT');
    }
    throw new AppError('AI provider request failed', 502, 'AI_PROVIDER_ERROR');
  }

  if (!response.ok) {
    throw new AppError(
      `AI provider returned status ${response.status}`,
      502,
      'AI_PROVIDER_ERROR'
    );
  }

  let data;
  try {
    data = await response.json();
  } catch {
    throw new AppError('AI provider returned invalid JSON', 502, 'AI_PROVIDER_ERROR');
  }

  const choice = data && Array.isArray(data.choices) ? data.choices[0] : null;
  if (!choice || !choice.message) {
    throw new AppError('AI provider returned an empty response', 502, 'AI_PROVIDER_ERROR');
  }

  return choice.message;
}

module.exports = {
  chatCompletion,
};
