---
name: openai
description: Use this to write code to call an LLM using LiteLLM with OpenAI as the provider, including Structured Outputs
---

# Calling an LLM via OpenAI

These instructions allow you to write code to call an LLM using LiteLLM, with OpenAI as the provider (called directly, not through OpenRouter).

## Setup

The OPENAI_API_KEY must be set in the .env file in the project root and loaded in as an environment variable (e.g. with `python-dotenv`). LiteLLM reads `OPENAI_API_KEY` from the environment automatically; never hard-code the key.

The uv project must include litellm, pydantic and python-dotenv.
`uv add litellm pydantic python-dotenv`

## Code snippets

Use code like these examples in order to call OpenAI.

### Imports and constants

```python
from dotenv import find_dotenv, load_dotenv
from litellm import completion

load_dotenv(find_dotenv(usecwd=True))
MODEL = "openai/gpt-6-luna"
```

### Code to call OpenAI for a text response

```python
response = completion(model=MODEL, messages=messages, reasoning_effort="low")
result = response.choices[0].message.content
```

### Code to call OpenAI for a Structured Outputs response

```python
response = completion(model=MODEL, messages=messages, response_format=MyBaseModelSubclass, reasoning_effort="low")
result = response.choices[0].message.content
result_as_object = MyBaseModelSubclass.model_validate_json(result)
```
